package main

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	inboundkafka "github.com/claudioed/warehouse-planning/internal/adapters/inbound/kafka"
	outboundkafka "github.com/claudioed/warehouse-planning/internal/adapters/outbound/kafka"
	"github.com/claudioed/warehouse-planning/internal/application/errdesc"
	"github.com/claudioed/warehouse-planning/internal/application/usecases"
	"github.com/claudioed/warehouse-planning/internal/domain/shiftprojection"
)

// The shift projection (docs/adr/0031) is OFF by default: each consumer runs
// only with its group set, the pass only with an interval above zero.
const (
	envPathBacklogGroup          = "PATH_BACKLOG_CONSUMER_GROUP"
	envPathHeadcountGroup        = "PATH_HEADCOUNT_CONSUMER_GROUP"
	envProjectionInterval        = "SHIFT_PROJECTION_INTERVAL"
	envProjectionBuffer          = "SHIFT_PROJECTION_BUFFER"
	envProjectionBacklogInterval = "SHIFT_PROJECTION_BACKLOG_INTERVAL"
	envProjectionHeadsInterval   = "SHIFT_PROJECTION_HEADCOUNT_INTERVAL"
	envProjectionMinUnits        = "SHIFT_PROJECTION_MIN_COMPLETED_UNITS"
	envProjectionMinHeadHours    = "SHIFT_PROJECTION_MIN_HEAD_HOURS"
	envProjectionPlanRate        = "SHIFT_PROJECTION_PLAN_RATE_FALLBACK"
)

// staleIntervals: an input older than this many producer intervals is stale.
const staleIntervals = 3

type projectionConfig struct {
	backlogGroup, headcountGroup string
	interval                     time.Duration
	params                       shiftprojection.Params
}

// loadProjectionConfig reads the shift projection variables. An unset one
// keeps its default; an unusable one is a boot error that names it.
func loadProjectionConfig(env func(string) string) (projectionConfig, error) {
	c := projectionConfig{
		backlogGroup: env(envPathBacklogGroup), headcountGroup: env(envPathHeadcountGroup),
		params: shiftprojection.DefaultParams(),
	}
	p := envParser{env: env}
	c.interval = p.duration(envProjectionInterval, 0, true)
	c.params.Buffer = p.duration(envProjectionBuffer, c.params.Buffer, true)
	c.params.BacklogStaleAfter = staleIntervals * p.duration(envProjectionBacklogInterval, time.Minute, false)
	c.params.HeadcountStaleAfter = staleIntervals * p.duration(envProjectionHeadsInterval, time.Minute, false)
	if raw := env(envProjectionMinUnits); raw != "" {
		n, err := strconv.Atoi(raw)
		p.check(envProjectionMinUnits, err == nil && n >= 1)
		c.params.MinCompletedUnits = n
	}
	if raw := env(envProjectionMinHeadHours); raw != "" {
		h, err := strconv.ParseFloat(raw, 64)
		p.check(envProjectionMinHeadHours, err == nil && h > 0)
		c.params.MinHeadHours = h
	}
	if raw := env(envProjectionPlanRate); raw != "" {
		on, err := strconv.ParseBool(raw)
		p.check(envProjectionPlanRate, err == nil)
		c.params.PlanRateFallback = on
	}
	// The same topic under one group would split its partitions between the
	// two consumers and each would miss messages.
	if c.headcountGroup != "" && c.headcountGroup == env(envLaborGroup) && p.err == nil {
		p.err = fmt.Errorf("%s must differ from %s: both read %s", envPathHeadcountGroup, envLaborGroup, inboundkafka.LaborTopic)
	}
	return c, p.err
}

// envParser keeps the first unusable variable.
type envParser struct {
	env func(string) string
	err error
}

func (p *envParser) check(name string, ok bool) {
	if !ok && p.err == nil {
		p.err = fmt.Errorf("%s: unusable value %q", name, p.env(name))
	}
}

// duration reads a Go duration; zeroOK allows 0.
func (p *envParser) duration(name string, fallback time.Duration, zeroOK bool) time.Duration {
	raw := p.env(name)
	if raw == "" {
		return fallback
	}
	d, err := time.ParseDuration(raw)
	p.check(name, err == nil && (d > 0 || (zeroOK && d == 0)))
	return d
}

// consumerSpecs adds the snapshot consumers whose group is set.
func (c projectionConfig) consumerSpecs(ad adapters, logger *slog.Logger) ([]consumerSpec, map[string]string) {
	var specs []consumerSpec
	groups := map[string]string{}
	if c.backlogGroup != "" {
		groups[envPathBacklogGroup] = c.backlogGroup
		specs = append(specs, consumerSpec{"path-backlog", inboundkafka.WorkPlanningTopic, envPathBacklogGroup, func(brokers []string, group string) runner {
			record := &usecases.RecordPathBacklog{UoW: ad.uow, ProcessedEvents: ad.processedEvents, Store: ad.shiftProjection}
			return inboundkafka.NewPathBacklogConsumer(brokers, group, record, logger)
		}})
	}
	if c.headcountGroup != "" {
		groups[envPathHeadcountGroup] = c.headcountGroup
		specs = append(specs, consumerSpec{"path-headcount", inboundkafka.LaborTopic, envPathHeadcountGroup, func(brokers []string, group string) runner {
			record := &usecases.RecordPathHeadcount{UoW: ad.uow, ProcessedEvents: ad.processedEvents, Store: ad.shiftProjection}
			return inboundkafka.NewPathHeadcountConsumer(brokers, group, record, logger)
		}})
	}
	return specs, groups
}

// startShiftProjection starts the scheduled pass; nil worker when off. It is
// an outbox writer, so it is stopped with the consumers, before the relay.
func startShiftProjection(c projectionConfig, ad adapters, logger *slog.Logger) (*worker, func()) {
	if c.interval <= 0 {
		return nil, func() {}
	}
	project := &usecases.ProjectShift{
		Store: ad.shiftProjection, Plans: ad.coveringPlans, Outbox: ad.outbox,
		Encoder: outboundkafka.NewEncoder(), UnitOfWork: ad.uow, Params: c.params,
		// A tenth of slack, so a tick that fires a little early is not skipped.
		MinGap: c.interval - c.interval/10,
	}
	ctx, stop := context.WithCancel(context.Background())
	w := &worker{name: "shift projection", done: make(chan struct{})}
	go func() {
		defer close(w.done)
		logger.Info("shift projection running", "interval", c.interval.String())
		ticker := time.NewTicker(c.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if _, err := project.Execute(ctx); err != nil && ctx.Err() == nil {
					logger.Error("shift projection pass failed; the next pass retries", "error", errdesc.Safe(err))
				}
			}
		}
	}()
	return w, stop
}

// withShiftProjection adds the pass, when on, to the workers that stop with
// the consumers.
func withShiftProjection(c projectionConfig, ad adapters, logger *slog.Logger, consumers []*worker, closeConsumers func()) ([]*worker, func()) {
	projector, stop := startShiftProjection(c, ad, logger)
	if projector == nil {
		return consumers, closeConsumers
	}
	return append(consumers, projector), func() {
		stop()
		closeConsumers()
	}
}
