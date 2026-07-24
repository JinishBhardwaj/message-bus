package rabbitmq

import (
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const testSource = "orders.created"

func TestDecodeDeadLetter_NoHeader(t *testing.T) {
	if got := decodeDeadLetter(nil, testSource, 3); got != nil {
		t.Fatalf("expected nil DeadLetter for nil headers, got %+v", got)
	}
	if got := decodeDeadLetter(amqp.Table{}, testSource, 3); got != nil {
		t.Fatalf("expected nil DeadLetter for headers with no x-death, got %+v", got)
	}
}

// TestDecodeDeadLetter_SingleStageMatch is the ordinary, single-retry-cycle
// case this adapter's own topology produces: exactly one native x-death
// entry, from the stage-1 retry queue's TTL expiry.
func TestDecodeDeadLetter_SingleStageMatch(t *testing.T) {
	deathAt := time.Date(2026, 7, 23, 14, 5, 47, 0, time.UTC)
	headers := amqp.Table{
		"x-death": []interface{}{
			amqp.Table{
				"queue":        "orders.created.retry.1",
				"reason":       "expired",
				"count":        int64(1),
				"routing-keys": []interface{}{"orders.created.retry.1"},
				"time":         deathAt,
			},
		},
	}

	dl := decodeDeadLetter(headers, testSource, 3)
	if dl == nil {
		t.Fatal("expected non-nil DeadLetter")
	}
	if dl.RetryCount != 1 {
		t.Errorf("RetryCount = %d, want 1", dl.RetryCount)
	}
	if dl.RetryStage != 1 {
		t.Errorf("RetryStage = %d, want 1", dl.RetryStage)
	}
	if dl.MaxRetryStages != 3 {
		t.Errorf("MaxRetryStages = %d, want 3", dl.MaxRetryStages)
	}
	if dl.OriginalRoutingKey != testSource {
		t.Errorf("OriginalRoutingKey = %q, want %q (must never leak the retry-stage queue's internal routing key)", dl.OriginalRoutingKey, testSource)
	}
	if dl.FailureReason != "expired" {
		t.Errorf("FailureReason = %q, want %q", dl.FailureReason, "expired")
	}
	if !dl.DeathAt.Equal(deathAt) {
		t.Errorf("DeathAt = %v, want %v", dl.DeathAt, deathAt)
	}
}

// TestDecodeDeadLetter_MultiStageEscalation simulates a message that has
// escalated through stage 1 and stage 2: two matching x-death entries
// (most-recent-first, as RabbitMQ documents it), each from a different
// stage's retry queue. The mapping must pick the HIGHEST stage as
// authoritative for RetryStage/FailureReason/DeathAt, and SUM every
// matching entry's count for RetryCount.
func TestDecodeDeadLetter_MultiStageEscalation(t *testing.T) {
	stage1At := time.Date(2026, 7, 23, 14, 0, 0, 0, time.UTC)
	stage2At := time.Date(2026, 7, 23, 14, 10, 0, 0, time.UTC)

	headers := amqp.Table{
		"x-death": []interface{}{
			// Most-recent-first.
			amqp.Table{
				"queue":        "orders.created.retry.2",
				"reason":       "expired",
				"count":        int64(1),
				"routing-keys": []interface{}{"orders.created.retry.2"},
				"time":         stage2At,
			},
			amqp.Table{
				"queue":        "orders.created.retry.1",
				"reason":       "expired",
				"count":        int64(1),
				"routing-keys": []interface{}{"orders.created.retry.1"},
				"time":         stage1At,
			},
		},
	}

	dl := decodeDeadLetter(headers, testSource, 3)
	if dl == nil {
		t.Fatal("expected non-nil DeadLetter")
	}
	if dl.RetryStage != 2 {
		t.Errorf("RetryStage = %d, want 2 (the highest matched stage)", dl.RetryStage)
	}
	if dl.RetryCount != 2 {
		t.Errorf("RetryCount = %d, want 2 (sum of every matching entry's count)", dl.RetryCount)
	}
	if dl.OriginalRoutingKey != testSource {
		t.Errorf("OriginalRoutingKey = %q, want %q", dl.OriginalRoutingKey, testSource)
	}
	if !dl.DeathAt.Equal(stage2At) {
		t.Errorf("DeathAt = %v, want %v (the highest-stage entry's time)", dl.DeathAt, stage2At)
	}
	if len(dl.History) != 2 {
		t.Fatalf("History length = %d, want 2", len(dl.History))
	}
	// History is oldest-first, built from the full raw x-death array.
	if !dl.History[0].DeathAt.Equal(stage1At) || !dl.History[1].DeathAt.Equal(stage2At) {
		t.Errorf("History order wrong: %+v", dl.History)
	}
}

// TestDecodeDeadLetter_ForeignProducerFallback simulates x-death metadata
// from a non-conformant/foreign producer: no entry's "queue" matches any of
// this source's own retry-stage queue names. The mapping must fall back to
// cycle-1 behavior: entry 0, RetryStage defaulting to 1, and
// OriginalRoutingKey read from that entry's own routing-keys field.
func TestDecodeDeadLetter_ForeignProducerFallback(t *testing.T) {
	deathAt := time.Date(2026, 7, 23, 14, 5, 47, 0, time.UTC)
	headers := amqp.Table{
		"x-death": []interface{}{
			amqp.Table{
				"queue":        "some.other.queue",
				"reason":       "maxlen",
				"count":        int64(3),
				"routing-keys": []interface{}{"some.other.routing.key"},
				"time":         deathAt,
			},
		},
	}

	dl := decodeDeadLetter(headers, testSource, 3)
	if dl == nil {
		t.Fatal("expected non-nil DeadLetter")
	}
	if dl.RetryStage != 1 {
		t.Errorf("RetryStage = %d, want 1 (best-effort default for a foreign topology)", dl.RetryStage)
	}
	if dl.RetryCount != 3 {
		t.Errorf("RetryCount = %d, want 3", dl.RetryCount)
	}
	if dl.FailureReason != "maxlen" {
		t.Errorf("FailureReason = %q, want %q", dl.FailureReason, "maxlen")
	}
	if dl.OriginalRoutingKey != "some.other.routing.key" {
		t.Errorf("OriginalRoutingKey = %q, want %q", dl.OriginalRoutingKey, "some.other.routing.key")
	}
	if dl.MaxRetryStages != 3 {
		t.Errorf("MaxRetryStages = %d, want 3", dl.MaxRetryStages)
	}
}

func TestDecodeDeadLetter_ForeignProducer_MissingRoutingKeysFallsBackToMainQueue(t *testing.T) {
	headers := amqp.Table{
		"x-death": []interface{}{
			amqp.Table{
				"queue":  "some.other.queue",
				"reason": "rejected",
				"count":  int64(1),
			},
		},
	}
	dl := decodeDeadLetter(headers, testSource, 3)
	if dl == nil {
		t.Fatal("expected non-nil DeadLetter")
	}
	if dl.OriginalRoutingKey != testSource {
		t.Errorf("OriginalRoutingKey = %q, want fallback %q", dl.OriginalRoutingKey, testSource)
	}
}

func TestDecodeDeadLetter_ForeignProducer_ZeroCountNeverSurfacedBelowOne(t *testing.T) {
	headers := amqp.Table{
		"x-death": []interface{}{
			amqp.Table{"queue": "some.other.queue", "reason": "rejected"},
		},
	}
	dl := decodeDeadLetter(headers, testSource, 3)
	if dl == nil {
		t.Fatal("expected non-nil DeadLetter")
	}
	if dl.RetryCount != 1 {
		t.Errorf("RetryCount = %d, want floor of 1 (envelope contract forbids retry_count < 1)", dl.RetryCount)
	}
}

func TestDecodeDeadLetter_MatchedStages_ZeroCountFloorsToRetryStage(t *testing.T) {
	deathAt := time.Date(2026, 7, 23, 14, 5, 47, 0, time.UTC)
	headers := amqp.Table{
		"x-death": []interface{}{
			amqp.Table{
				"queue": "orders.created.retry.2",
				"time":  deathAt,
				// deliberately no "count" field at all.
			},
		},
	}
	dl := decodeDeadLetter(headers, testSource, 3)
	if dl == nil {
		t.Fatal("expected non-nil DeadLetter")
	}
	if dl.RetryStage != 2 {
		t.Fatalf("RetryStage = %d, want 2", dl.RetryStage)
	}
	if dl.RetryCount != 2 {
		t.Errorf("RetryCount = %d, want floor of RetryStage (2)", dl.RetryCount)
	}
}

// TestDecodeDeadLetter_MissingReasonSubstitutesPoisonMessage confirms both
// the top-level FailureReason and every History entry's FailureReason fall
// back to "poison_message" when the underlying raw x-death entry's own
// "reason" field is missing or empty — this is what guarantees
// consumer.go's terminal parking republish never trips
// bus.EncodeMessage's dead_letter validation (empty failure_reason is a
// hard encode failure).
func TestDecodeDeadLetter_MissingReasonSubstitutesPoisonMessage(t *testing.T) {
	deathAt := time.Date(2026, 7, 23, 14, 5, 47, 0, time.UTC)
	headers := amqp.Table{
		"x-death": []interface{}{
			amqp.Table{
				"queue": "orders.created.retry.1",
				"count": int64(1),
				"time":  deathAt,
				// deliberately no "reason" field at all.
			},
		},
	}
	dl := decodeDeadLetter(headers, testSource, 3)
	if dl == nil {
		t.Fatal("expected non-nil DeadLetter")
	}
	if dl.FailureReason != "poison_message" {
		t.Errorf("FailureReason = %q, want %q", dl.FailureReason, "poison_message")
	}
	if len(dl.History) != 1 || dl.History[0].FailureReason != "poison_message" {
		t.Errorf("History = %+v, want a single poison_message entry", dl.History)
	}
}

func TestDecodeDeadLetter_NonTableEntriesAreIgnored(t *testing.T) {
	headers := amqp.Table{
		"x-death": []interface{}{"not-a-table", 42},
	}
	if got := decodeDeadLetter(headers, testSource, 3); got != nil {
		t.Fatalf("expected nil DeadLetter when no x-death entry is a well-formed table, got %+v", got)
	}
}

func TestDecodeDeadLetter_WrongShapedXDeathIsIgnored(t *testing.T) {
	headers := amqp.Table{"x-death": "not-a-list"}
	if got := decodeDeadLetter(headers, testSource, 3); got != nil {
		t.Fatalf("expected nil DeadLetter for a malformed x-death value, got %+v", got)
	}
}
