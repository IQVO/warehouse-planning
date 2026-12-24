package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	inboundhttp "github.com/claudioed/warehouse-planning/internal/adapters/inbound/http"
	inboundkafka "github.com/claudioed/warehouse-planning/internal/adapters/inbound/kafka"
	outboundkafka "github.com/claudioed/warehouse-planning/internal/adapters/outbound/kafka"
	outboxrelay "github.com/claudioed/warehouse-planning/internal/adapters/outbound/outbox"
	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/telemetry"
	"github.com/claudioed/warehouse-planning/internal/application/ports"
	"github.com/claudioed/warehouse-planning/internal/application/usecases"
)

// Environment variables the context cannot run without (ADR 0016). Each boot
// error below names its variable.
const (
	envDatabaseURL         = "DATABASE_URL"
	envKafkaBrokers        = "KAFKA_BROKERS"
	envEventPublisher      = "EVENT_PUBLISHER"
	envLaborGroup          = "LABOR_CAPACITY_CONSUMER_GROUP"
	envStorageGroup        = "STORAGE_CAPACITY_CONSUMER_GROUP"
	envDemandConsumerGrp   = "DEMAND_CONSUMER_GROUP"
	envDockGroup           = "DOCK_APPOINTMENT_CONSUMER_GROUP"
	envObservedGroup       = "OBSERVED_CAPACITY_CONSUMER_GROUP"
	envLaborStandardGroup  = "LABOR_STANDARD_CONSUMER_GROUP"
	envProcessFlowGroup    = "PROCESS_FLOW_CONSUMER_GROUP"
	envScheduledShiftGroup = "SCHEDULED_SHIFT_CONSUMER_GROUP"
	envDemandSiteID        = "DEMAND_SITE_ID"
	envOutboxRelayInterval = "OUTBOX_RELAY_INTERVAL"
	envOutboxMaxAttempts   = "OUTBOX_MAX_ATTEMPTS"
)

// retiredInboundGroup is the consumer-group variable of the retired source of
// the inbound labour demand: inbound-receiving's DockAppointment* events
// (ADR 0017), replaced by dock-scheduling's (ADR 0020). A deployment that still
// sets it is a stale one, and the fleet rule is that it fails loudly at boot
// instead of silently degrading (an unread topic and an empty model).
const retiredInboundGroup = "INBOUND_DEMAND_CONSUMER_GROUP"

var (
	errMissingDatabaseURL = errors.New("DATABASE_URL is required: this context runs on real Postgres, there is no in-memory mode")
	errMissingBrokers     = errors.New("KAFKA_BROKERS is required: this context runs on real Kafka (outbox relay, consumers, /readyz)")
)

// runtimeEnv is the validated part of the environment that selects the real
// runtime: the brokers, the consumer groups and the demand site.
type runtimeEnv struct {
	brokers []string
	// groups maps a consumer's group variable (LABOR_CAPACITY_CONSUMER_GROUP,
	// ...) to its value; every consumer always runs, so every entry is
	// present.
	groups map[string]string
	// demandSiteID (DEMAND_SITE_ID) is the FALLBACK site: for an order whose
	// event carries no site_id (ADR 0021) and for a task completion whose
	// event carries no site_id (ADR 0028; a completion with one is attributed
	// to it). Dock appointments carry their own site_id and do not use it
	// (ADR 0020).
	demandSiteID string
}

// consumerGroupEnvs are the eight Kafka consumers of cmd/api, each with the
// env var that carries its STABLE group id (never a literal, never a default:
// a default would let a locally run process join the live group).
var consumerGroupEnvs = []string{envLaborGroup, envStorageGroup, envDemandConsumerGrp, envDockGroup, envObservedGroup, envLaborStandardGroup, envProcessFlowGroup, envScheduledShiftGroup}

// loadRuntime validates the environment before anything is opened or bound:
// DATABASE_URL, KAFKA_BROKERS, every consumer group and DEMAND_SITE_ID are
// mandatory, and EVENT_PUBLISHER may only be `kafka`. Every error names the
// variable (ADR 0016).
func loadRuntime(env func(string) string) (runtimeEnv, error) {
	if env(envDatabaseURL) == "" {
		return runtimeEnv{}, errMissingDatabaseURL
	}
	rt := runtimeEnv{brokers: splitBrokers(env(envKafkaBrokers)), groups: map[string]string{}}
	if len(rt.brokers) == 0 {
		return runtimeEnv{}, errMissingBrokers
	}
	if err := parsePublisherMode(env(envEventPublisher)); err != nil {
		return runtimeEnv{}, err
	}
	if env(retiredInboundGroup) != "" {
		return runtimeEnv{}, fmt.Errorf("%s is no longer supported: the inbound labour demand is read from dock-scheduling (warehouse.dock-scheduling.events), not inbound-receiving; unset it and set %s (ADR 0020)", retiredInboundGroup, envDockGroup)
	}
	for _, name := range consumerGroupEnvs {
		group := env(name)
		if group == "" {
			return runtimeEnv{}, fmt.Errorf("%s is required: the consumer always runs on real Kafka under a stable group id", name)
		}
		rt.groups[name] = group
	}
	rt.demandSiteID = env(envDemandSiteID)
	if rt.demandSiteID == "" {
		return runtimeEnv{}, fmt.Errorf("%s is required: orders and task completions without a site_id need a fallback, so that site must be configured", envDemandSiteID)
	}
	return rt, nil
}

// splitBrokers splits KAFKA_BROKERS on commas, trimming blanks.
func splitBrokers(raw string) []string {
	var out []string
	for _, b := range strings.Split(raw, ",") {
		if b = strings.TrimSpace(b); b != "" {
			out = append(out, b)
		}
	}
	return out
}

// parsePublisherMode validates EVENT_PUBLISHER: unset or "kafka". The log sink
// is gone (ADR 0016); the variable stays because the chart and
// warehouse-infra set it.
func parsePublisherMode(raw string) error {
	switch raw {
	case "", "kafka":
		return nil
	case "log":
		return errors.New("EVENT_PUBLISHER=log is not supported: this context publishes to real Kafka")
	default:
		return fmt.Errorf("EVENT_PUBLISHER: unknown value %q (want kafka)", raw)
	}
}

// newReadiness builds the /readyz gate: the drain gate plus a Postgres ping
// and a Kafka broker answering a topic-less metadata request (never topics:
// the broker auto-creates them on first write), cached 3s, bounded 2s. The
// ping is a parameter so the gate is testable without a pool.
func newReadiness(ping func(context.Context) error, brokers []string) *inboundhttp.Readiness {
	return inboundhttp.NewReadiness(inboundhttp.DefaultReadinessTTL, inboundhttp.DefaultReadinessTimeout,
		inboundhttp.Dependency{Name: "postgres", Check: ping},
		inboundhttp.Dependency{Name: "kafka", Check: outboundkafka.NewBrokerCheck(brokers).Check},
	)
}

// worker is a started background loop and the channel closed once it
// returned.
type worker struct {
	name string
	done chan struct{}
}

// runner is the part of a Kafka consumer the composition root drives.
type runner interface {
	Run(ctx context.Context) error
	Close() error
}

// consumerSpec is one Kafka consumer: its log name, topic, the env var that
// carries its group id and how to build it once the group is resolved.
type consumerSpec struct {
	name, topic, groupEnv string
	build                 func(brokers []string, group string) runner
}

// consumerSpecs lists the eight consumers; they are always on. encoder is the
// fan-out encoder the labor consumer's labour plan drift outboxes with.
func consumerSpecs(ad adapters, rt runtimeEnv, register *usecases.RegisterProcessCapacityConstraint, encoder ports.EventEncoder, logger *slog.Logger) []consumerSpec {
	return []consumerSpec{
		// ADR 0023 decision 3: the same ShiftPlanCommitted line also upserts
		// the committed heads and raises LabourPlanDriftDetected, in the
		// claim's unit of work.
		{"labor-capacity", inboundkafka.LaborTopic, envLaborGroup, func(brokers []string, group string) runner {
			commitments := &usecases.RecordShiftCommitment{
				Commitments: ad.committedHeads, Plans: ad.labourPlans,
				Outbox: ad.outbox, Encoder: encoder, UnitOfWork: ad.uow,
			}
			consumer := inboundkafka.NewLaborCapacityConsumer(brokers, group, register, commitments, ad.processedEvents, ad.uow, logger)
			// ADR 0029 decision 6: a plan that names a scheduled shift gives the
			// LABOR constraint the shift's window instead of the event time's.
			consumer.Windows = &usecases.ScheduledShiftWindow{Plans: ad.labourPlans, Shifts: ad.scheduledShifts}
			return consumer
		}},
		{"storage-capacity", inboundkafka.FacilityTopic, envStorageGroup, func(brokers []string, group string) runner {
			return inboundkafka.NewStorageCapacityConsumer(brokers, group, ad.storageTally, ad.processedEvents, ad.uow, logger)
		}},
		{"order-demand", inboundkafka.OrderTopic, envDemandConsumerGrp, func(brokers []string, group string) runner {
			record := &usecases.RecordOrderDemand{UoW: ad.uow, ProcessedEvents: ad.processedEvents, Demand: ad.orderDemand}
			return inboundkafka.NewOrderDemandConsumer(brokers, group, rt.demandSiteID, record, logger)
		}},
		// ADR 0017 / ADR 0020: dock appointments (dock-scheduling, attributed
		// by the events' own site_id) and task completions
		// (fulfillment-execution; ADR 0028: the event's own site_id, else the
		// DEMAND_SITE_ID fallback), each into its own read model.
		{"dock-appointments", inboundkafka.DockSchedulingTopic, envDockGroup, func(brokers []string, group string) runner {
			record := &usecases.RecordInboundAppointment{UoW: ad.uow, ProcessedEvents: ad.processedEvents, Appointments: ad.inboundAppointments}
			return inboundkafka.NewDockAppointmentConsumer(brokers, group, record, logger)
		}},
		{"observed-capacity", inboundkafka.FulfillmentTopic, envObservedGroup, func(brokers []string, group string) runner {
			record := &usecases.RecordObservedCompletion{UoW: ad.uow, ProcessedEvents: ad.processedEvents, Observed: ad.observedCapacity}
			return inboundkafka.NewObservedCapacityConsumer(brokers, group, rt.demandSiteID, record, logger)
		}},
		// ADR 0022: labor-performance's engineered standards, into the local
		// copy the capacity plans price their steps with.
		{"labor-standards", inboundkafka.LaborPerformanceTopic, envLaborStandardGroup, func(brokers []string, group string) runner {
			record := &usecases.RecordLaborStandard{UoW: ad.uow, ProcessedEvents: ad.processedEvents, Standards: ad.laborStandards}
			return inboundkafka.NewLaborStandardConsumer(brokers, group, record, logger)
		}},
		// ADR 0025: process-path-management's process flows, into the local
		// copy the path capacity resolves a path id from (flows first).
		{"process-flows", inboundkafka.ProcessPathManagementTopic, envProcessFlowGroup, func(brokers []string, group string) runner {
			record := &usecases.RecordProcessFlow{UoW: ad.uow, ProcessedEvents: ad.processedEvents, Flows: ad.processFlows}
			return inboundkafka.NewProcessFlowConsumer(brokers, group, record, newProcessFlowMetrics(logger), logger)
		}},
		// ADR 0029: workforce-scheduling's scheduled shifts, into the local copy
		// a labour plan fills its shift window from.
		{"scheduled-shifts", inboundkafka.WorkforceSchedulingTopic, envScheduledShiftGroup, func(brokers []string, group string) runner {
			record := &usecases.RecordScheduledShift{UoW: ad.uow, ProcessedEvents: ad.processedEvents, Shifts: ad.scheduledShifts}
			return inboundkafka.NewScheduledShiftConsumer(brokers, group, record, ad.shiftMetrics, logger)
		}},
	}
}

// newProcessFlowMetrics builds the process flow message counter; a failure to
// register it runs the consumer un-instrumented (a nil port is a no-op), never
// refuses to boot.
func newProcessFlowMetrics(logger *slog.Logger) ports.ProcessFlowMetrics {
	metrics, err := telemetry.NewProcessFlowMetrics()
	if err != nil {
		logger.Warn("process flow metrics not registered; the consumer runs without its counter", "error", err)
		return nil
	}
	return metrics
}

// newScheduledShiftMetrics builds the scheduled shift message counter and the
// window-disagreement counter; a failure to register them runs the service
// un-instrumented (a nil port is a no-op), never refuses to boot.
func newScheduledShiftMetrics(logger *slog.Logger) *telemetry.ScheduledShiftMetrics {
	metrics, err := telemetry.NewScheduledShiftMetrics()
	if err != nil {
		logger.Warn("scheduled shift metrics not registered; the service runs without its counters", "error", err)
		return nil
	}
	return metrics
}

// startConsumers starts every consumer; they are always on. The readers dial
// lazily inside Run, so a broker outage never blocks boot. Run only ever
// returns on error (including the plain context.Canceled of an orderly
// shutdown), never nil: a message that fails transiently does NOT end Run, it
// is retried with backoff and its offset is committed only after it succeeds.
func startConsumers(specs []consumerSpec, rt runtimeEnv, logger *slog.Logger) ([]*worker, func()) {
	ctx, stop := context.WithCancel(context.Background())
	var (
		workers []*worker
		closers []func() error
	)
	for _, spec := range specs {
		group := rt.groups[spec.groupEnv]
		consumer := spec.build(rt.brokers, group)
		w := &worker{name: spec.name + " consumer", done: make(chan struct{})}
		workers = append(workers, w)
		closers = append(closers, consumer.Close)
		go func() {
			defer close(w.done)
			logger.Info("consumer running", "consumer", spec.name, "topic", spec.topic, "group_id", group, "brokers", rt.brokers)
			if err := consumer.Run(ctx); !errors.Is(err, context.Canceled) {
				logger.Error("consumer stopped", "consumer", spec.name, "error", err)
			}
		}()
	}
	return workers, func() {
		stop()
		for _, closeFn := range closers {
			_ = closeFn()
		}
	}
}

// parseRelayInterval reads OUTBOX_RELAY_INTERVAL (a Go duration such as
// "500ms" or "2s", or plain seconds), defaulting to 1s when unset,
// malformed or non-positive -- the interval is a tuning knob, never a
// reason to refuse to boot.
func parseRelayInterval(raw string, logger *slog.Logger) time.Duration {
	if raw == "" {
		return outboxrelay.DefaultInterval
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		if secs, serr := strconv.ParseFloat(raw, 64); serr == nil {
			d, err = time.Duration(secs*float64(time.Second)), nil
		}
	}
	if err != nil || d <= 0 {
		logger.Warn("invalid OUTBOX_RELAY_INTERVAL; using the default", "value", raw, "default", outboxrelay.DefaultInterval)
		return outboxrelay.DefaultInterval
	}
	return d
}

// outboxMaxAttempts reads OUTBOX_MAX_ATTEMPTS (gap fix D12, ADR 0013): how
// many times an outbox row may fail before the relay excludes it from
// claims. Unset = the fleet default (20); 0 = unlimited; negative or
// unparsable values log a warning and use the default, so a typo never
// silently removes the cap.
func outboxMaxAttempts(raw string, logger *slog.Logger) int {
	if raw == "" {
		return outboxrelay.DefaultMaxAttempts
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		logger.Warn("invalid OUTBOX_MAX_ATTEMPTS; using the default", "value", raw, "default", outboxrelay.DefaultMaxAttempts)
		return outboxrelay.DefaultMaxAttempts
	}
	return n
}

// startOutboxRelay starts the always-on relay goroutine over the Kafka sink.
// Kafka is dialled lazily on the first send, never here, so a broker outage
// cannot crash the process at boot.
func startOutboxRelay(store outboxrelay.Store, brokers []string, logger *slog.Logger) (*worker, func(), error) {
	if len(brokers) == 0 {
		return nil, nil, errMissingBrokers
	}
	kafkaSink := outboundkafka.NewRelaySink(brokers)
	closeSink := func() {
		if err := kafkaSink.Close(); err != nil {
			logger.Error("kafka relay sink close failed", "error", err)
		}
	}
	interval := parseRelayInterval(os.Getenv(envOutboxRelayInterval), logger)
	maxAttempts := outboxMaxAttempts(os.Getenv(envOutboxMaxAttempts), logger)
	relay := outboxrelay.NewRelay(store, kafkaSink, logger, outboxrelay.WithInterval(interval), outboxrelay.WithMaxAttempts(maxAttempts))

	ctx, stop := context.WithCancel(context.Background())
	w := &worker{name: "outbox-relay", done: make(chan struct{})}
	go func() {
		defer close(w.done)
		defer closeSink()
		logger.Info("outbox relay running", "publisher", "kafka", "interval", interval, "max_attempts", maxAttempts, "topic", outboundkafka.Topic)
		if err := relay.Run(ctx); !errors.Is(err, context.Canceled) {
			logger.Error("outbox relay stopped", "error", err)
		}
	}()
	return w, stop, nil
}
