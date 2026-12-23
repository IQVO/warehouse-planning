//go:build integration

package main

import (
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"gopkg.in/yaml.v3"
)

const (
	topicScheduling = "warehouse.workforce-scheduling.events"
	pinnedScheduler = "../../internal/adapters/inbound/kafka/testdata/workforce-scheduling.asyncapi.yaml"
	goldenShiftID   = "0194f3c2-7b1a-7c3e-8a5d-1234567890ab"
	nightPlanPath   = "/labour-plans/WH1/NIGHT/PICK"
)

// goldenShiftEvents returns the wire bytes of the producer's own examples,
// read from the PINNED AsyncAPI (scheduled, rescheduled, cancelled).
func goldenShiftEvents(t *testing.T) map[string][]byte {
	t.Helper()
	raw, err := os.ReadFile(pinnedScheduler)
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Components struct {
			Messages map[string]struct {
				Examples []struct {
					Name    string         `yaml:"name"`
					Payload map[string]any `yaml:"payload"`
				} `yaml:"examples"`
			} `yaml:"messages"`
		} `yaml:"components"`
	}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	out := map[string][]byte{}
	for _, message := range []string{"ShiftScheduled", "ShiftCancelled"} {
		for _, ex := range doc.Components.Messages[message].Examples {
			b, err := json.Marshal(ex.Payload)
			if err != nil {
				t.Fatal(err)
			}
			out[ex.Name] = b
		}
	}
	for _, name := range []string{"scheduled", "rescheduled", "cancelled"} {
		if out[name] == nil {
			t.Fatalf("the pinned spec has no %q example", name)
		}
	}
	return out
}

// putUntilVersion repeats the PUT until the plan answers 200 at version want.
func putUntilVersion(t *testing.T, s *service, body string, want int64) planAnswer {
	t.Helper()
	var got planAnswer
	waitFor(t, 90*time.Second, "the PUT to follow the reschedule", func() bool {
		status, raw := s.try(http.MethodPut, nightPlanPath, body)
		if status != http.StatusOK {
			return false
		}
		mustDecode(t, raw, &got)
		return got.Version == want
	})
	return got
}

type planAnswer struct {
	ScheduledShiftID string  `json:"scheduled_shift_id"`
	WindowSource     string  `json:"window_source"`
	ShiftStart       string  `json:"shift_start"`
	Hours            float64 `json:"hours"`
	ShiftID          string  `json:"shift_id"`
	Version          int64   `json:"version"`
}

// putUntil retries the PUT until it answers want: the copy is event-fed, so a
// retryable 422 scheduled-shift-unknown is the answer until the event lands.
func putUntil(t *testing.T, s *service, body string, want int, what string) string {
	t.Helper()
	var raw string
	waitFor(t, 90*time.Second, what, func() bool {
		var status int
		status, raw = s.try(http.MethodPut, nightPlanPath, body)
		return status == want
	})
	return raw
}

// The scheduled shift as the owner of the window, end to end on the REAL entry
// point, real Postgres and real Kafka: the plan is refused (retryable) while
// the copy has not heard of the shift, the producer's golden ShiftScheduled is
// consumed, a PUT with ONLY the scheduled_shift_id reads back the filled window,
// the golden reschedule moves it on the next PUT, the golden cancel closes it
// with a 409, and the outbound LabourPlanCommitted names the shift.
func TestScheduledShiftOwnsTheWindowOnRealPostgresAndKafka(t *testing.T) {
	_, dbURL := startPostgres(t)
	_, brokers := startKafka(t)
	for _, topic := range []string{topicLabor, topicFacility, topicOrders, topicDock, topicFulfil, topicLaborPerf, topicScheduling} {
		createTopic(t, brokers, topic)
	}
	e := env{dbURL: dbURL, brokers: brokers, addr: freeAddr(t)}
	s := e.start(t)
	golden := goldenShiftEvents(t)
	key := []byte(goldenShiftID)
	onlyTheShift := `{"planned_heads":5,"rate_units_per_hour":40,"installed_stations":8,"scheduled_shift_id":"` + goldenShiftID + `"}`

	// 1. The copy is behind: the same request is refused as retryable, nothing stored.
	status, raw := s.try(http.MethodPut, nightPlanPath, onlyTheShift)
	if status != http.StatusUnprocessableEntity {
		t.Fatalf("PUT before the event = %d %s, want 422", status, raw)
	}
	assertProblem(t, raw, "scheduled-shift-unknown")

	// 2. The producer's golden ShiftScheduled arrives; the retry now succeeds.
	produce(t, brokers, topicScheduling, kafkago.Message{Key: key, Value: golden["scheduled"]})
	var created planAnswer
	mustDecode(t, putUntil(t, s, onlyTheShift, http.StatusCreated, "the copy to learn the scheduled shift"), &created)
	if created.ShiftStart != "2026-12-22T01:00:00Z" || created.Hours != 8 || created.WindowSource != "scheduled-shift" ||
		created.ScheduledShiftID != goldenShiftID || created.ShiftID != "NIGHT" || created.Version != 1 {
		t.Fatalf("created = %+v, want the golden window 22:00-03:00 for 8 h, source scheduled-shift", created)
	}
	var read planAnswer
	mustDecode(t, s.call(http.MethodGet, nightPlanPath, "", http.StatusOK), &read)
	if read != created {
		t.Fatalf("GET = %+v, want what the PUT answered %+v", read, created)
	}

	// 3. The golden reschedule (higher version) moves the window on the next PUT.
	produce(t, brokers, topicScheduling, kafkago.Message{Key: key, Value: golden["rescheduled"]})
	moved := putUntilVersion(t, s, onlyTheShift, 2)
	if moved.ShiftStart != "2026-12-22T02:00:00Z" || moved.Hours != 8 {
		t.Fatalf("moved = %+v, want the rescheduled window 23:00-03:00 for 8 h", moved)
	}

	// 4. The golden cancel is terminal: a 409, whatever the caller sends.
	produce(t, brokers, topicScheduling, kafkago.Message{Key: key, Value: golden["cancelled"]})
	raw = putUntil(t, s, onlyTheShift, http.StatusConflict, "the PUT to see the cancel")
	assertProblem(t, raw, "scheduled-shift-cancelled")

	// 5. The outbound event names the shift (additive, optional) on both versions.
	assertCommittedEventsNameTheShift(t, brokers)
}

func assertCommittedEventsNameTheShift(t *testing.T, brokers []string) {
	t.Helper()
	for i, m := range consumeAll(t, brokers, topicEvents, 2) {
		env := assertEnvelope(t, m, "events")
		var data struct {
			ScheduledShiftID string `json:"scheduled_shift_id"`
			Version          int64  `json:"version"`
		}
		mustDecode(t, string(env.Data), &data)
		if !strings.HasSuffix(env.Type, ".LabourPlanCommitted") || data.ScheduledShiftID != goldenShiftID || data.Version != int64(i+1) {
			t.Fatalf("event %d = %s %+v, want LabourPlanCommitted v%d naming the shift", i, env.Type, data, i+1)
		}
	}
}
