// Command planning-projector is the WRITER of the warehouse-planning
// analytics read side (ADR 0005). It consumes the analytics topic
// (warehouse.warehouse-planning.analytics) under a fixed, env-supplied
// consumer group, projects each capacity-plan event into the ANALYTICAL
// database (a separate database, own migrations) and serves only /healthz
// and /readyz on an admin port. It is the only writer of that database; the
// read-only reports binary is cmd/planning-reports.
//
// It never touches the OLTP database. Kafka is dialled lazily (the reader
// connects inside its first fetch), so a broker outage at boot does not crash
// the process; the analytical database dial and migrations are retried
// through internal/bootretry because the first outbound connection of an
// Istio-injected pod is reset ~10s after start.
//
// Telemetry (gap fix D21, ADR 0015): like cmd/api, cmd/mcp and
// cmd/planning-reports it calls telemetry.Setup with service name
// warehouse-planning-projector and reads OTEL_EXPORTER_OTLP_ENDPOINT
// (default localhost:4317), SERVICE_VERSION (default dev) and ENVIRONMENT
// (default local). Export never blocks boot.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	inboundhttp "github.com/claudioed/warehouse-planning/internal/adapters/inbound/http"
	inboundkafka "github.com/claudioed/warehouse-planning/internal/adapters/inbound/kafka"
	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/analyticsstore"
	outboundkafka "github.com/claudioed/warehouse-planning/internal/adapters/outbound/kafka"
	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/postgres"
	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/telemetry"
	"github.com/claudioed/warehouse-planning/internal/application/errdesc"
	"github.com/claudioed/warehouse-planning/internal/bootretry"
)

const (
	// shutdownTimeout bounds the admin server drain and the wait for the
	// consumer loop to commit/dead-letter the message it was handling.
	shutdownTimeout = 10 * time.Second

	// defaultMigrationsPath is the analytical migrations directory relative
	// to the repo root / the image's /app.
	defaultMigrationsPath = "analytics/migrations"

	// projectorServiceName is this binary's OTel service.name.
	projectorServiceName = "warehouse-planning-projector"
)

// config is the projector's environment.
type config struct {
	analyticsURL   string
	brokers        []string
	group          string
	migrationsPath string
	adminAddr      string
	logLevel       string
}

var (
	errMissingAnalyticsURL = errors.New("ANALYTICS_DATABASE_URL is required: the projector writes only to the analytical database")
	errMissingBrokers      = errors.New("KAFKA_BROKERS is required: the projector consumes the analytics topic")
	errMissingGroup        = errors.New("ANALYTICS_CONSUMER_GROUP is required: the projector always consumes the analytics topic under a stable group id")
)

// loadConfig reads the environment through getenv (os.Getenv in main).
func loadConfig(getenv func(string) string) (config, error) {
	or := func(key, fallback string) string {
		if v := getenv(key); v != "" {
			return v
		}
		return fallback
	}
	c := config{
		analyticsURL:   getenv("ANALYTICS_DATABASE_URL"),
		group:          getenv("ANALYTICS_CONSUMER_GROUP"),
		migrationsPath: or("ANALYTICS_MIGRATIONS_PATH", defaultMigrationsPath),
		adminAddr:      or("ADMIN_ADDR", ":8091"),
		logLevel:       or("LOG_LEVEL", "info"),
	}
	if c.analyticsURL == "" {
		return config{}, errMissingAnalyticsURL
	}
	for _, b := range strings.Split(getenv("KAFKA_BROKERS"), ",") {
		if b = strings.TrimSpace(b); b != "" {
			c.brokers = append(c.brokers, b)
		}
	}
	if len(c.brokers) == 0 {
		return config{}, errMissingBrokers
	}
	if c.group == "" {
		return config{}, errMissingGroup
	}
	return c, nil
}

func main() {
	if err := run(); err != nil {
		slog.Error("planning-projector exited with error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := loadConfig(os.Getenv)
	if err != nil {
		return err
	}
	logger := newLogger(cfg.logLevel)
	slog.SetDefault(logger)

	otelShutdown, err := setupTelemetry(logger)
	if err != nil {
		return err
	}
	defer flushTelemetry(logger, otelShutdown) // runs after the pool and the consumer are closed

	pool, err := openAnalyticsPool(context.Background(), logger, cfg.analyticsURL, cfg.migrationsPath)
	if err != nil {
		return err
	}
	defer pool.Close() // runs last: after the consumer loop has stopped touching it

	consumer := inboundkafka.NewAnalyticsConsumer(cfg.brokers, outboundkafka.AnalyticsTopic, cfg.group,
		analyticsstore.NewProjection(pool), logger)
	defer func() {
		if err := consumer.Close(); err != nil {
			logger.Error("closing the analytics consumer failed", "error", err)
		}
	}()

	readiness := newReadiness(pool.Ping, cfg.brokers)
	admin := &http.Server{Addr: cfg.adminAddr, Handler: newAdminMux(readiness), ReadHeaderTimeout: 5 * time.Second}
	adminErr := make(chan error, 1)
	go func() {
		logger.Info("projector admin server listening", "addr", cfg.adminAddr)
		if err := admin.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			adminErr <- err
		}
	}()

	consumerCtx, cancelConsumer := context.WithCancel(context.Background())
	defer cancelConsumer()
	consumerDone := make(chan error, 1)
	go func() {
		logger.Info("analytics consumer running", "topic", outboundkafka.AnalyticsTopic, "group_id", cfg.group, "brokers", cfg.brokers)
		consumerDone <- consumer.Run(consumerCtx)
	}()

	sig, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	select {
	case err := <-consumerDone:
		// The consumer only returns on cancellation or an unrecoverable
		// reader/commit failure: exit non-zero so the pod restarts.
		return fmt.Errorf("analytics consumer stopped unexpectedly: %w", err)
	case err := <-adminErr:
		return fmt.Errorf("admin server failed: %w", err)
	case <-sig.Done():
	}

	// Graceful shutdown: flip readiness first, drain the admin server, then
	// let the consumer finish the message in flight (commit or dead-letter)
	// before the pool closes.
	readiness.SetNotReady()
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	shutdownErr := admin.Shutdown(ctx)
	cancelConsumer()
	select {
	case err := <-consumerDone:
		if err != nil && !errors.Is(err, context.Canceled) {
			logger.Warn("analytics consumer stopped with an error during shutdown", "error", err)
		}
	case <-ctx.Done():
		logger.Warn("analytics consumer did not stop before the shutdown deadline")
	}
	return shutdownErr
}

// newReadiness builds the /readyz gate: the drain gate plus a ping of the
// analytical Postgres and a Kafka broker answering a topic-less metadata
// request (never topics: the broker auto-creates them on first write),
// cached 3s, bounded 2s.
func newReadiness(ping func(context.Context) error, brokers []string) *inboundhttp.Readiness {
	return inboundhttp.NewReadiness(inboundhttp.DefaultReadinessTTL, inboundhttp.DefaultReadinessTimeout,
		inboundhttp.Dependency{Name: "analytics-postgres", Check: ping},
		inboundhttp.Dependency{Name: "kafka", Check: outboundkafka.NewBrokerCheck(brokers).Check},
	)
}

// newAdminMux serves /healthz (liveness, never flipped) and /readyz (drain
// gate, then the real dependency checks of newReadiness).
func newAdminMux(readiness *inboundhttp.Readiness) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("/readyz", inboundhttp.ReadyzHandler(readiness))
	return mux
}

// openAnalyticsPool applies the analytical migrations over the direct DSN,
// opens the writer pool and pings it, each under boot retry.
func openAnalyticsPool(ctx context.Context, logger *slog.Logger, url, migrationsPath string) (*pgxpool.Pool, error) {
	if err := bootretry.Retry(ctx, logger, "run analytics migrations", func() error {
		return postgres.RunMigrations(url, migrationsPath)
	}); err != nil {
		return nil, err
	}
	pool, err := analyticsstore.NewPool(ctx, url)
	if err != nil {
		return nil, err
	}
	if err := bootretry.Retry(ctx, logger, "ping analytics database", func() error { return pool.Ping(ctx) }); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

// setupTelemetry installs the OTLP trace and metric providers exactly like
// the other three binaries (gap fix D21, ADR 0015): service name
// warehouse-planning-projector, SERVICE_VERSION, ENVIRONMENT (read by the
// telemetry adapter) and OTEL_EXPORTER_OTLP_ENDPOINT. Export never blocks:
// an unreachable Collector only drops telemetry.
func setupTelemetry(logger *slog.Logger) (func(context.Context) error, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	version := getenvOr("SERVICE_VERSION", "dev")
	endpoint := getenvOr("OTEL_EXPORTER_OTLP_ENDPOINT", telemetry.DefaultOTLPEndpoint)
	serviceName := getenvOr("OTEL_SERVICE_NAME", projectorServiceName)
	shutdown, err := telemetry.Setup(ctx, serviceName, version, endpoint)
	if err != nil {
		return nil, fmt.Errorf("telemetry setup: %w", err)
	}
	logger.Info("telemetry configured", "service_name", serviceName, "service_version", version,
		"environment", telemetry.Environment(), "otlp_endpoint", endpoint)
	return shutdown, nil
}

// flushTelemetry flushes and closes the providers, bounded; a failure is
// logged, never returned.
func flushTelemetry(logger *slog.Logger, shutdown func(context.Context) error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := shutdown(ctx); err != nil {
		logger.Error("telemetry shutdown failed", "error", err)
	}
}

// getenvOr returns the environment variable key, or fallback when it is
// unset or empty.
func getenvOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	switch strings.ToLower(level) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return slog.New(telemetry.WithTraceContext(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl, ReplaceAttr: errdesc.ReplaceAttr})))
}
