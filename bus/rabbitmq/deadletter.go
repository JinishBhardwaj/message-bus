package rabbitmq

import (
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/JinishBhardwaj/message-bus-golang/bus"
)

// decodeDeadLetter translates a delivery's native "x-death" AMQP header into
// the provider-agnostic *bus.DeadLetter shape, INCLUDING the tiered-retry-
// stage fields (RetryStage/MaxRetryStages) — cycle 2 / GO-RABBIT-REBUILD.
// It returns nil if headers carries no x-death entries at all (the message
// has never been dead-lettered), which callers must treat as RetryCount ==
// 0.
//
// This is the ONLY place in this adapter that reads x-death. Whatever a
// message's wire body claims about dead_letter is NEVER trusted for this
// purpose — RetryCount/RetryStage and the rest of DeadLetter are always
// provider-surfaced fresh from this header on every single delivery, per
// bus/doc.go section 4.
//
// mainQueue is the source/queue name being consumed (used both to recognize
// this source's own retry-stage queue names, per ParseRetryStage, and as
// the OriginalRoutingKey fallback). maxRetryStages is the number of
// tiered-retry stages configured for this source (len(Config.RetryTTLs)),
// copied verbatim onto the returned DeadLetter so a Handler can tell
// "current stage / total stages" without any out-of-band configuration
// knowledge.
//
// # Cycle-2 rebuild: which x-death entries carry this source's tiered-retry
// # history
//
// Cycle 1's topology produced exactly TWO x-death entries per retry cycle (a
// "rejected" entry from the main queue's native reject, immediately
// followed by an "expired" entry from the one retry queue's TTL
// bounce-back), and the mapping picked whichever entry's "queue" field
// equaled the main queue/source name.
//
// Cycle 2's tiered-retry topology (topology.go) changes this: the main
// queue carries no dead-letter arguments at all, so consumer.go manually
// publishes a failed delivery directly to the SELECTED retry-stage queue
// rather than relying on a native main-queue reject. That manual publish is
// a plain AMQP publish, not a native dead-letter event, so RabbitMQ does
// NOT append an x-death entry for it. The one hop that remains fully
// native — and therefore the one hop that keeps appending real x-death
// entries — is each retry-stage queue's own TTL expiry bouncing the
// message back onto MainExchange (routing key = the source). That produces
// exactly ONE new native x-death entry per retry cycle now (not two), with
// "queue" equal to the retry-stage queue name for whichever stage the
// message was most recently escalated to, and "reason" always the
// RabbitMQ-native string "expired".
//
// So decodeDeadLetter selects every entry whose "queue" field matches one
// of source's own retry-stage queue names (ParseRetryStage), rather than
// the cycle-1 "entry whose queue equals the source itself" rule (no such
// entry is ever produced by this adapter's own topology anymore — that rule
// is kept only as a defensive fallback for a non-conformant/foreign
// producer, below). Under normal operation there is at most one matching
// entry per stage, and:
//
//   - RetryStage = the highest stage number found among matching entries
//     (the most recently reached stage).
//   - RetryCount = the sum of every matching entry's "count" field (normally
//     == the number of matching entries == RetryStage).
//   - OriginalRoutingKey is NEVER read from a matching entry's
//     "routing-keys" field: every such entry's "routing-keys" reflects the
//     retry-stage queue's own internal routing key, never the message's
//     true original routing key. It is always set to mainQueue directly.
//   - FailureReason/DeathAt are read from the chosen (highest-stage)
//     matching entry.
//   - History is still built from the FULL raw x-death array (oldest
//     first), not just the matching entries.
//
// If NO entry matches any of source's retry-stage queue names (e.g. the
// message arrived with x-death metadata from some other, non-conformant
// producer/topology), this function falls back to cycle 1's original
// behavior: entry 0 (RabbitMQ documents x-death as most-recent-first),
// RetryStage defaulting to 1 (best-effort — there is no reliable way to
// recover a real stage number from a foreign topology), and
// OriginalRoutingKey read from that entry's own "routing-keys" field,
// falling back to mainQueue if empty.
//
// # Never surface an empty failure_reason
//
// bus.EncodeMessage hard-fails encoding a Message whose DeadLetter is
// present but malformed (RetryCount < 1, empty OriginalRoutingKey, empty
// FailureReason, or a zero DeathAt). A genuinely native x-death entry
// ALWAYS carries a non-empty "reason" (RabbitMQ itself only ever writes one
// of "rejected", "expired", "maxlen"), so this can only be empty for a
// malformed/incomplete x-death entry (e.g. a non-conformant producer, or a
// hand-constructed test fixture). To guarantee consumer.go's terminal
// parking republish never trips that encode-time hard failure via a
// dead_letter.history entry inherited verbatim from this function's own
// output, every FailureReason this function produces — both the top-level
// one and every History entry's — falls back to "poison_message" (the same
// fallback string decide.go's decidePostHandler already uses for an empty
// handler-supplied Reject reason) whenever the underlying raw x-death
// entry's own "reason" field is missing or empty. After this fallback, a
// DeadLetter/DeadLetterEvent this function returns can never carry an empty
// FailureReason, so bus.EncodeMessage's validation is defense-in-depth only
// and is never actually triggered by this adapter's real code paths.
func decodeDeadLetter(headers amqp.Table, mainQueue string, maxRetryStages int) *bus.DeadLetter {
	if headers == nil {
		return nil
	}
	raw, ok := headers[xDeathHeader]
	if !ok {
		return nil
	}
	entries, ok := raw.([]interface{})
	if !ok || len(entries) == 0 {
		return nil
	}

	tables := make([]amqp.Table, 0, len(entries))
	for _, e := range entries {
		if t, ok := e.(amqp.Table); ok {
			tables = append(tables, t)
		}
	}
	if len(tables) == 0 {
		return nil
	}

	type stageMatch struct {
		stage int
		table amqp.Table
	}
	var matches []stageMatch
	for _, t := range tables {
		q, _ := t["queue"].(string)
		if q == "" {
			continue
		}
		if stage, ok := ParseRetryStage(q, mainQueue); ok {
			matches = append(matches, stageMatch{stage: stage, table: t})
		}
	}

	var chosen amqp.Table
	var retryStage, retryCount int
	var originalRoutingKey string

	if len(matches) > 0 {
		sum := 0
		for _, m := range matches {
			sum += xDeathCount(m.table)
			if m.stage > retryStage {
				retryStage = m.stage
				chosen = m.table
			}
		}
		retryCount = sum
		if retryCount < 1 {
			// Reaching this branch means at least one matching dead-letter
			// event occurred; never surface a RetryCount of 0 for it (the
			// envelope wire contract requires dead_letter.retry_count >=
			// 1).
			retryCount = retryStage
		}
		originalRoutingKey = mainQueue
	} else {
		chosen = tables[0]
		retryStage = 1
		retryCount = xDeathCount(chosen)
		if retryCount < 1 {
			retryCount = 1
		}
		originalRoutingKey = xDeathRoutingKey(chosen)
		if originalRoutingKey == "" {
			originalRoutingKey = mainQueue
		}
	}

	dl := &bus.DeadLetter{
		RetryCount:         retryCount,
		OriginalRoutingKey: originalRoutingKey,
		FailureReason:      xDeathReason(chosen),
		DeathAt:            xDeathTime(chosen),
		RetryStage:         retryStage,
		MaxRetryStages:     maxRetryStages,
	}
	if history := xDeathHistory(tables); len(history) > 0 {
		dl.History = history
	}
	return dl
}

// xDeathHistory builds an oldest-first []bus.DeadLetterEvent from the full
// x-death array. RabbitMQ documents x-death as most-recent-first, so this
// reverses it. Each entry's FailureReason falls back to "poison_message" per
// this file's doc comment above ("never surface an empty failure_reason").
func xDeathHistory(tables []amqp.Table) []bus.DeadLetterEvent {
	history := make([]bus.DeadLetterEvent, 0, len(tables))
	for i := len(tables) - 1; i >= 0; i-- {
		t := tables[i]
		history = append(history, bus.DeadLetterEvent{
			FailureReason: xDeathReason(t),
			DeathAt:       xDeathTime(t),
		})
	}
	return history
}

func xDeathCount(t amqp.Table) int {
	switch v := t["count"].(type) {
	case int64:
		return int(v)
	case int32:
		return int(v)
	case int16:
		return int(v)
	case int:
		return v
	default:
		return 0
	}
}

func xDeathRoutingKey(t amqp.Table) string {
	rks, ok := t["routing-keys"].([]interface{})
	if !ok || len(rks) == 0 {
		return ""
	}
	s, _ := rks[0].(string)
	return s
}

func xDeathString(t amqp.Table, key string) string {
	s, _ := t[key].(string)
	return s
}

// xDeathReason reads entry["reason"], falling back to
// fallbackFailureReason if missing/empty — see this file's doc comment,
// "never surface an empty failure_reason" section.
func xDeathReason(t amqp.Table) string {
	if r := xDeathString(t, "reason"); r != "" {
		return r
	}
	return fallbackFailureReason
}

func xDeathTime(t amqp.Table) time.Time {
	tm, _ := t["time"].(time.Time)
	return tm.UTC()
}

// fallbackFailureReason is substituted for any raw x-death entry's
// missing/empty "reason" field, both at the top level and within each
// history entry, so a DeadLetter/DeadLetterEvent this file returns never
// carries an empty FailureReason. Deliberately the exact same constant
// value as decide.go's failureReasonPoisonMessage (byte-for-byte identical
// to the Python adapter's messagebus.rabbitmq.deadletter.
// _FALLBACK_FAILURE_REASON, which is in turn the same string
// messagebus.rabbitmq.decide.decide_post_handler falls back to).
const fallbackFailureReason = failureReasonPoisonMessage
