// Command api is the warehouse-planning composition root: it wires env
// config into adapters, adapters into use cases, and use cases into the HTTP
// router, the eight Kafka consumers (labor capacity, storage capacity, order
// demand, dock-scheduling appointments, observed task completions, labor-performance's labour standards,
// process-path-management's flows, workforce-scheduling's scheduled shifts) and the outbox relay, all on real Postgres and real Kafka (ADR
// 0016): there is no in-memory mode, no log sink and no consumer that is off.
//
// Environment:
//
//	HTTP_ADDR                        listen address (default :8080)
//	DATABASE_URL                     Postgres DSN (REQUIRED: there is no in-memory mode, ADR 0016)
//	MIGRATIONS_DATABASE_URL          direct DSN for the boot migrations (default DATABASE_URL)
//	MIGRATIONS_PATH                  migrations directory (default internal/adapters/outbound/postgres/migrations)
//	KAFKA_BROKERS                    comma-separated brokers (REQUIRED: relay, consumers, /readyz)
//	EVENT_PUBLISHER                  kafka (default kafka); log is a boot error
//	OUTBOX_RELAY_INTERVAL            relay poll interval (Go duration or seconds, default 1s)
//	OUTBOX_MAX_ATTEMPTS              failures before the relay excludes a row (default 20, 0 = unlimited; ADR 0013)
//	LABOR_CAPACITY_CONSUMER_GROUP    stable group id of the labor-capacity consumer (REQUIRED)
//	STORAGE_CAPACITY_CONSUMER_GROUP  stable group id of the storage-capacity consumer (REQUIRED)
//	DEMAND_CONSUMER_GROUP            stable group id of the order-demand consumer (REQUIRED)
//	DOCK_APPOINTMENT_CONSUMER_GROUP  stable group id of the dock-appointment consumer on dock-scheduling's topic (REQUIRED, ADR 0020)
//	INBOUND_DEMAND_CONSUMER_GROUP    RETIRED (ADR 0017's inbound-receiving source): setting it is a boot error
//	OBSERVED_CAPACITY_CONSUMER_GROUP stable group id of the task-completion consumer (REQUIRED, ADR 0017)
//	LABOR_STANDARD_CONSUMER_GROUP    stable group id of the labour-standard consumer on labor-performance's topic (REQUIRED, ADR 0022)
//	PROCESS_FLOW_CONSUMER_GROUP      stable group id of the process flow consumer on process-path-management's topic (REQUIRED, ADR 0025)
//	SCHEDULED_SHIFT_CONSUMER_GROUP   stable group id of the scheduled shift consumer on workforce-scheduling's topic (REQUIRED, ADR 0029)
//	PATH_BACKLOG_CONSUMER_GROUP      shift projection (ADR 0031): consumer of wes-work-planning's topic (optional, unset = off)
//	PATH_HEADCOUNT_CONSUMER_GROUP    consumer of workforce-management's head counts (optional, unset = off)
//	SHIFT_PROJECTION_INTERVAL        projection pass interval (default 0 = off); SHIFT_PROJECTION_BUFFER (10m),
//	                                 _BACKLOG_INTERVAL and _HEADCOUNT_INTERVAL (1m, stale after 3),
//	                                 _MIN_COMPLETED_UNITS (10), _MIN_HEAD_HOURS (0.25), _PLAN_RATE_FALLBACK (false)
//	DEMAND_SITE_ID                   fallback site for orders and task completions without a site_id (REQUIRED; ADR 0021, ADR 0028)
//	OTEL_EXPORTER_OTLP_ENDPOINT      OTLP/gRPC collector (default localhost:4317)
//	SHUTDOWN_DRAIN_DELAY             wait after flipping /readyz before closing (default 5s)
//	LOG_LEVEL, SERVICE_VERSION, ENVIRONMENT, CORS_ALLOWED_ORIGINS
//
// A missing or rejected variable is a boot error that names it, raised before
// the listener binds. GET /readyz is 200 only while Postgres answers a ping
// AND a Kafka broker answers a metadata request (verdict cached 3s, bounded
// 2s); /healthz is liveness only. The process exits non-zero when the relay or
// a consumer returns on its own, so the orchestrator restarts it.
package main

import (
	"context"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	inboundhttp "github.com/claudioed/warehouse-planning/internal/adapters/inbound/http"
	outboundkafka "github.com/claudioed/warehouse-planning/internal/adapters/outbound/kafka"
	outboxrelay "github.com/claudioed/warehouse-planning/internal/adapters/outbound/outbox"
	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/postgres"
	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/telemetry"
	"github.com/claudioed/warehouse-planning/internal/application/ports"
	"github.com/claudioed/warehouse-planning/internal/application/usecases"
	"github.com/claudioed/warehouse-planning/internal/bootretry"
)

// shutdownTimeout bounds the HTTP server's graceful drain.
const shutdownTimeout = 10 * time.Second

// consumerDrainTimeout bounds how long shutdown waits for each Kafka
// consumer's Run loop to actually return after its context is cancelled,
// mirroring the HTTP server's own Shutdown budget -- a consumer that does
// not stop within this window is logged and shutdown proceeds anyway.
const consumerDrainTimeout = 10 * time.Second

// defaultMigrationsPath is this service's migrations/ directory relative
// to the repo root (the WORKDIR a container image or `go run ./cmd/api`
// from the repo root both use).
const defaultMigrationsPath = "internal/adapters/outbound/postgres/migrations"

func main() {
	if err := run(context.Background()); err != nil {
		slog.Error("service exited with error", "error", err)
		os.Exit(1)
	}
}

// run boots the service and serves until SIGINT/SIGTERM or until ctx is
// cancelled (the integration test stops the real entry point that way).
func run(ctx context.Context) error {
	logger := newLogger(getenv("LOG_LEVEL", "info"))
	slog.SetDefault(logger)

	// Misconfiguration is refused before anything is opened or bound (ADR 0016).
	rt, err := loadRuntime(os.Getenv)
	if err != nil {
		return err
	}
	projection, err := loadProjectionConfig(os.Getenv)
	if err != nil {
		return err
	}

	otelShutdown, planMetrics, err := setupTelemetry(logger)
	if err != nil {
		return err
	}
	defer otelShutdown()

	httpAddr := getenv("HTTP_ADDR", ":8080")
	migrationsPath := getenv("MIGRATIONS_PATH", defaultMigrationsPath)

	// closeAdapters (pool.Close) is deferred FIRST so it runs LAST, after the
	// HTTP drain, the consumers and the relay have all stopped.
	ad, closeAdapters, err := buildAdapters(ctx, os.Getenv(envDatabaseURL), migrationsPath, logger)
	if err != nil {
		return err
	}
	defer closeAdapters()
	pcRepo := ad.processCapacities

	// ADR 0005: every domain event is enqueued twice in the same unit of
	// work, on the integration topic and on the analytics topic
	// (ProcessCapacity events integration-only: the analytics stream is
	// plan facts only).
	encoder := outboundkafka.NewFanoutEncoder()
	register := &usecases.RegisterProcessCapacityConstraint{
		Repo: pcRepo,
		// The aggregate's ProcessCapacityRegistered/ProcessCapacityChanged
		// events are outboxed in the SAME unit of work as the save (also
		// when the labor consumer drives this use case: its Do joins the
		// consumer's open unit of work).
		Outbox: ad.outbox, Encoder: encoder, UnitOfWork: ad.uow,
	}
	pathCapacity := &usecases.GetProcessPathCapacity{
		ProcessPaths:      &usecases.FlowPathFinder{Flows: ad.processFlows},
		ProcessCapacities: pcRepo,
		StationStandards:  ad.stationStandards, Tally: ad.tallyReader,
	}
	expectedDemand := &usecases.GetExpectedDemand{Demand: ad.orderDemand}
	readiness := newReadiness(ad.pool.Ping, rt.brokers)
	server := buildServer(ad, register, pathCapacity, encoder, expectedDemand, planMetrics, readiness)
	httpServer := &http.Server{
		Addr:              httpAddr,
		Handler:           inboundhttp.NewRouter(server),
		ReadHeaderTimeout: 5 * time.Second,
	}

	// The consumers are always on; their readers dial lazily inside Run.
	// ADR 0031: the shift projection's consumers, off unless configured.
	projectionSpecs, projectionGroups := projection.consumerSpecs(ad, logger)
	maps.Copy(rt.groups, projectionGroups)
	specs := append(consumerSpecs(ad, rt, register, encoder, logger), projectionSpecs...)
	consumers, closeConsumers := startConsumers(specs, rt, logger)

	// The outbox relay runs next to the consumers. It never dials Kafka at
	// boot (the writer connects lazily on its first send), so a broker
	// outage cannot crash the process. It is stopped and drained SEPARATELY
	// from the consumers above, and LAST (see serveUntilSignal): an event
	// committed by the HTTP drain or a consumer's last message must not be
	// stranded until the next pod boots.
	relayRunner, closeRelay, err := startOutboxRelay(ad.outboxStore, rt.brokers, logger)
	if err != nil {
		closeConsumers()
		return err
	}

	// The idempotency-key retention purge (ADR 0026 addendum, 2026-11-23)
	// runs next to the consumers and the relay, always on: it deletes the
	// key rows past ports.IdempotencyRetention in bounded hourly passes.
	purgeRunner, closePurge := startIdempotencyPurge(ad.idempotency, logger)

	// The projection pass writes to the outbox: it stops with the consumers.
	consumers, closeConsumers = withShiftProjection(projection, ad, logger, consumers, closeConsumers)

	return serveUntilSignal(ctx, logger, httpServer, readiness, append(consumers, purgeRunner), closeConsumers, closePurge, relayRunner, closeRelay)
}

// buildServer assembles the REST inbound adapter's Server from the wired
// adapters/use cases. Split out of run() only to keep that function
// within the lint's length budget.
func buildServer(
	ad adapters,
	register *usecases.RegisterProcessCapacityConstraint,
	pathCapacity *usecases.GetProcessPathCapacity,
	encoder ports.EventEncoder,
	expectedDemand *usecases.GetExpectedDemand,
	planMetrics ports.PlanMetrics,
	readiness *inboundhttp.Readiness,
) *inboundhttp.Server {
	// ADR 0017: the same use case prices the plan's inbound demand and backs GET /inbound-demand.
	inboundDemand := &usecases.GetInboundDemand{Appointments: ad.inboundAppointments, Standards: ad.inboundStandards}
	server := &inboundhttp.Server{
		RegisterProcessCapacityConstraint: register,
		ProcessCapacities:                 ad.processCapacities,
		GetProcessPathCapacity:            pathCapacity,
		// Phase 4: every CapacityPlan write saves the aggregate and
		// inserts its CloudEvents into the outbox in ONE UnitOfWork.
		CreateCapacityPlan: &usecases.CreateCapacityPlan{
			PathCapacity: pathCapacity,
			Plans:        ad.capacityPlans,
			Outbox:       ad.outbox,
			Encoder:      encoder,
			UnitOfWork:   ad.uow,
			Demand:       expectedDemand,
			Inbound:      inboundDemand,
			Metrics:      planMetrics,
			// ADR 0022: each step priced with the labour standards copy.
			LaborStandards: ad.laborStandards,
			// ADR 0024: demand_source forecast reads the workload forecasts.
			Forecasts: ad.workloadForecasts,
		},
		PublishCapacityPlan: &usecases.PublishCapacityPlan{
			Plans:      ad.capacityPlans,
			Outbox:     ad.outbox,
			Encoder:    encoder,
			UnitOfWork: ad.uow,
		},
		CapacityPlans: ad.capacityPlans,

		// Station capacity (ADR 0002): operator-declared per-station
		// throughput, and the storage/station read model of a site.
		DeclareStationStandard: &usecases.DeclareStationStandard{Repo: ad.stationStandards},
		StationStandards:       ad.stationStandards,
		GetStorageCapacity:     &usecases.GetStorageCapacity{Tally: ad.tallyReader},

		// Expected demand (ADR 0004): the read model fed by the order
		// demand consumer; GET /demand and the plan's default demand read it.
		GetExpectedDemand: expectedDemand,

		// Inbound labour demand and observed capacity (ADR 0017).
		DeclareInboundLabourStandard: &usecases.DeclareInboundLabourStandard{Repo: ad.inboundStandards},
		InboundStandards:             ad.inboundStandards,
		GetInboundDemand:             inboundDemand,
		GetCapacityPlanVariance:      &usecases.GetCapacityPlanVariance{Plans: ad.capacityPlans, Observed: ad.observedCapacity},
		// Console remote list reads (REST only; no MCP tool).
		ListProcessPaths:  &usecases.ListProcessPaths{Paths: &usecases.FlowPathLister{Flows: ad.processFlows}},
		GetProcessPath:    &usecases.GetProcessPath{Paths: pathCapacity.ProcessPaths},
		ListCapacityPlans: &usecases.ListCapacityPlans{Plans: ad.planLister},
		// ADR 0024 decision 4: scenarios side by side (REST only).
		CompareCapacityPlans: &usecases.CompareCapacityPlans{Plans: ad.capacityPlans},

		// Readiness backs GET /readyz (graceful-shutdown fix): flipped to
		// not-ready as the FIRST step of shutdown (serveUntilSignal).
		UnitOfWork:  ad.uow,
		Idempotency: ad.idempotency,

		Readiness: readiness,
	}
	server.GetShiftProjection = &usecases.GetShiftProjection{Store: ad.shiftProjection}
	// ADR 0023: the workload forecast and the shift labour plan.
	wireRequirementSide(server, ad, encoder)
	return server
}

// adapters is the set of outbound adapters the composition root wires.
type adapters struct {
	processCapacities ports.ProcessCapacityRepository
	processedEvents   ports.ProcessedEventRepository
	storageTally      ports.StorageTallyRepository
	// tallyReader and stationStandards back the read-time station-capacity
	// composition (ADR 0002); tallyReader is the read side of storageTally.
	tallyReader      ports.StorageTallyReader
	stationStandards ports.StationStandardRepository
	// uow makes a Kafka message's claim + tally writes (and the labor
	// consumer's claim + constraint upsert) one atomic transaction; the
	// repositories above join it via ctx.
	uow ports.UnitOfWork
	// idempotency stores the Idempotency-Key answers (REST middleware).
	idempotency ports.IdempotencyStore

	// Phase 4: the CapacityPlan repository, the outbox write port and the
	// same outbox as the relay's drain source.
	capacityPlans ports.CapacityPlanRepository
	outbox        ports.OutboxRepository
	outboxStore   outboxrelay.Store

	// orderDemand is the expected-demand read model (ADR 0004), written by
	// the order demand consumer and read by GET /demand and plan creation.
	orderDemand ports.OrderDemandRepository

	// ADR 0017: the dock-appointment read model and the declared inbound
	// labour standards, and the observed-completion read model.
	inboundAppointments ports.InboundAppointmentRepository
	inboundStandards    ports.InboundStandardRepository
	observedCapacity    ports.ObservedCapacityRepository

	// laborStandards is the local copy of labor-performance's engineered
	// labour standards (ADR 0022), written by the labour-standard consumer
	// and read by plan creation.
	laborStandards ports.LaborStandardRepository

	// processFlows is the local copy of process-path-management's process
	// flows (ADR 0025), written by the process flow consumer and read by the
	// path capacity and the path reads (flows first).
	processFlows ports.ProcessFlowRepository

	// scheduledShifts is the local copy of workforce-scheduling's scheduled
	// shifts (ADR 0029), written by the scheduled shift consumer and read by
	// the labour plan commit (the shift window) and the labor consumer.
	// shiftMetrics counts the consumer's messages and the window
	// disagreements of a labour plan commit; nil when the counters could not
	// be registered.
	scheduledShifts ports.ScheduledShiftRepository
	shiftMetrics    *telemetry.ScheduledShiftMetrics
	// pathLister and planLister are the list-read sides of processPaths and
	// capacityPlans (the same repositories), behind GET /process-paths and
	// GET /capacity-plans.
	planLister ports.CapacityPlanLister

	// ADR 0023: the workload forecasts and the shift labour plans, and the
	// heads workforce-management committed for a plan's key (decision 3,
	// the labour plan drift).
	workloadForecasts ports.WorkloadForecastRepository
	labourPlans       ports.LabourPlanRepository
	committedHeads    ports.CommittedHeadsRepository

	// ADR 0031: the shift projection's local copies and state, and the labour
	// plan covering now.
	shiftProjection ports.ShiftProjectionStore
	coveringPlans   ports.CoveringLabourPlanFinder

	// pool is the Postgres pool (the readiness check pings it).
	pool *pgxpool.Pool
}

// buildAdapters wires the Postgres adapters, running the migrations first.
// An empty databaseURL is a boot error: there is no in-memory runtime (ADR
// 0016).
func buildAdapters(ctx context.Context, databaseURL, migrationsPath string, logger *slog.Logger) (adapters, func(), error) {
	noop := func() {}

	if databaseURL == "" {
		return adapters{}, noop, errMissingDatabaseURL
	}

	// The first outbound dial of an injected pod is reset ~10s after start
	// (Istio native sidecars), so migrations and the first ping retry with
	// backoff (internal/bootretry: 5 attempts, 1+2+4+8 = 15 s of backoff);
	// on exhaustion the LAST error is returned and
	// the process still refuses to boot.
	migrationsURL := migrationsDatabaseURL(databaseURL)
	if err := bootretry.Retry(ctx, logger, "run migrations", func() error {
		return postgres.RunMigrations(migrationsURL, migrationsPath)
	}); err != nil {
		return adapters{}, noop, err
	}
	pool, err := postgres.NewPool(ctx, databaseURL)
	if err != nil {
		return adapters{}, noop, err
	}
	if err := bootretry.Retry(ctx, logger, "ping postgres", func() error { return pool.Ping(ctx) }); err != nil {
		pool.Close()
		return adapters{}, noop, err
	}
	logger.Info("postgres adapters configured", "migrations_path", migrationsPath)
	outboxRepo := postgres.NewOutboxRepo(pool)
	tallyRepo := postgres.NewStorageTallyRepo(pool)
	planRepo := postgres.NewCapacityPlanRepo(pool)

	return adapters{
		processCapacities: postgres.NewProcessCapacityRepo(pool),
		processedEvents:   postgres.NewProcessedEventRepo(pool),
		storageTally:      tallyRepo,
		tallyReader:       tallyRepo,
		stationStandards:  postgres.NewStationStandardRepo(pool),
		uow:               postgres.NewUnitOfWork(pool),
		idempotency:       postgres.NewIdempotencyStore(pool),
		capacityPlans:     planRepo,
		outbox:            outboxRepo,
		outboxStore:       outboxRepo,
		orderDemand:       postgres.NewOrderDemandRepo(pool),

		inboundAppointments: postgres.NewInboundAppointmentRepo(pool),
		inboundStandards:    postgres.NewInboundStandardRepo(pool),
		observedCapacity:    postgres.NewObservedCapacityRepo(pool),
		laborStandards:      postgres.NewLaborStandardRepo(pool),
		processFlows:        postgres.NewProcessFlowRepo(pool),
		scheduledShifts:     postgres.NewScheduledShiftRepo(pool),
		shiftMetrics:        newScheduledShiftMetrics(logger),
		planLister:          planRepo,
		workloadForecasts:   postgres.NewWorkloadForecastRepo(pool),
		labourPlans:         postgres.NewLabourPlanRepo(pool),
		shiftProjection:     postgres.NewShiftProjectionStore(pool),
		coveringPlans:       postgres.NewLabourPlanRepo(pool),
		committedHeads:      postgres.NewCommittedHeadsRepo(pool),
		pool:                pool,
	}, pool.Close, nil
}

// migrationsDatabaseURL returns the DSN the golang-migrate boot step uses:
// MIGRATIONS_DATABASE_URL when set, else databaseURL itself. In the kind
// cluster DATABASE_URL points at PgBouncer (transaction pooling), which cannot
// honour golang-migrate's session-scoped pg_advisory_lock, so warehouse-infra
// also provisions MIGRATIONS_DATABASE_URL as a DIRECT Postgres DSN. Only the
// migration step uses it; the runtime pgxpool always uses DATABASE_URL. Where
// the split is not provisioned (local dev, CI) behaviour is unchanged.
func migrationsDatabaseURL(databaseURL string) string {
	return getenv("MIGRATIONS_DATABASE_URL", databaseURL)
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
