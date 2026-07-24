package rabbitmq

import (
	"strconv"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// This file defines the RabbitMQ wire topology constants and naming
// conventions for the cycle-2 TIERED RETRY topology. See doc.go for the
// full, exhaustive prose specification — every value here MUST be treated
// as normative and MUST be reproduced byte-for-byte (including argument
// names/types/units) by any other language binding's RabbitMQ adapter (the
// Python aio-pika adapter, messagebus.rabbitmq.topology) so the two can
// interoperate against the same broker.

const (
	// MainExchange is the single fixed topic exchange every application
	// message is published to, regardless of destination/source name. Not
	// configurable: every language binding of this bus hardcodes this exact
	// name so producers and consumers written in different languages/
	// processes still address the same exchange. Unchanged from cycle 1.
	MainExchange = "bus.topic"

	// MainExchangeType is MainExchange's declared type. Fixed to "topic".
	MainExchangeType = "topic"

	// DLXExchange is the single fixed topic exchange used for retry-stage
	// escalation routing, native bounce-back routing, AND terminal/parking
	// routing. Not configurable, for the same reason as MainExchange.
	// Unchanged from cycle 1.
	DLXExchange = "bus.dlx"

	// DLXExchangeType is DLXExchange's declared type.
	DLXExchangeType = "topic"

	// RetryQueueSuffix, together with a 1-indexed stage number, names each
	// per-source retry-STAGE queue: source "orders.created" stage 1 ->
	// "orders.created.retry.1" (see RetryStageQueueName). Fixed, not
	// configurable.
	RetryQueueSuffix = ".retry"

	// ParkingQueueSuffix names the per-source terminal dead-letter
	// ("parking") queue, appended to the source/destination name (e.g.
	// source "orders.created" -> parking queue "orders.created.parking").
	// Fixed, not configurable. Unchanged from cycle 1.
	ParkingQueueSuffix = ".parking"

	// HeaderFailureReason is a custom (non-envelope, transport-only) AMQP
	// message header this adapter sets on a message it parks directly onto
	// the terminal/parking destination when the message's body could not
	// be decoded as a valid envelope at all (failure_reason
	// "decode_error") and therefore no valid envelope-shaped dead_letter
	// could be embedded in the body. See doc.go section "Terminal routing
	// mechanics" for why this one case is handled differently from every
	// other terminal reason. Unchanged from cycle 1.
	HeaderFailureReason = "x-bus-failure-reason"

	// xDeathHeader is the AMQP header RabbitMQ itself populates on any
	// message that has passed through at least one native dead-lettering
	// event. It is read-only from this adapter's point of view; the
	// adapter only ever reads it (see deadletter.go), never writes it
	// directly.
	xDeathHeader = "x-death"

	// ContentType is the MIME-ish content-type string this adapter sets as
	// an AMQP `content_type` property to describe a message body as a
	// serialized messagebus.envelope.v1.Envelope protobuf message. This is
	// transport-only metadata: it is NOT part of the wire envelope itself
	// (there is no content_type field on the envelope, and decode never
	// reads this AMQP property) — it exists purely so provider-level
	// tooling (broker management UIs, etc.) can identify the payload
	// format. Mirrors the Python adapter's messagebus.codec.CONTENT_TYPE
	// exactly.
	ContentType = "application/vnd.google.protobuf; proto=messagebus.envelope.v1.Envelope"
)

// DefaultRetryStageTTLs is the default ORDERED list of escalating
// retry-stage TTLs used when Config.RetryTTLs is unset (or empty).
// len(DefaultRetryStageTTLs) is the default number of tiered-retry stages
// (N) — 3 — and therefore the default max_retry_stages a Consume call's
// MaxRetries option MUST match. Every language binding defaults to these
// exact values (mirrors the Python adapter's
// messagebus.rabbitmq.topology.DEFAULT_RETRY_STAGE_TTLS). An operator MAY
// override the whole list via Config.RetryTTLs, but doing so on only one
// side of a cross-language deployment sharing a broker produces a divergent
// (though still functionally correct) retry cadence — and, more
// importantly, the length of the list (the number of stages) MUST agree
// across every process that might declare a given source's topology first,
// or queue (re)declaration fails with a 406 PRECONDITION_FAILED channel
// error.
var DefaultRetryStageTTLs = []time.Duration{
	5 * time.Minute,
	1 * time.Hour,
	6 * time.Hour,
}

// RetryStageQueueName returns the fixed name of the 1-indexed stage's retry
// queue for source (e.g. RetryStageQueueName("orders.created", 2) ==
// "orders.created.retry.2"). stage MUST be a positive integer (>= 1); this
// is never validated at runtime here (every caller in this package derives
// stage from trusted, already-bounds-checked values), mirroring the Python
// side's equivalent naming function.
func RetryStageQueueName(source string, stage int) string {
	return source + RetryQueueSuffix + "." + strconv.Itoa(stage)
}

// RetryStageRoutingKey returns the DLXExchange routing key used to route a
// message into stage's retry queue for source. Always identical to
// RetryStageQueueName(source, stage) — this package deliberately never
// distinguishes "queue name" from "binding key" anywhere, to keep the
// topology unambiguous for a second-language implementer.
func RetryStageRoutingKey(source string, stage int) string {
	return RetryStageQueueName(source, stage)
}

// ParseRetryStage parses the 1-indexed stage number out of queue if (and
// only if) queue is exactly one of source's own retry-stage queue names
// (i.e. queue == RetryStageQueueName(source, stage) for some positive
// integer stage). Returns ok == false for any other queue name (a
// different source's retry queue, this source's main/parking queue, or a
// queue from an unrelated/non-conformant topology entirely).
//
// This is the single place that turns a raw x-death entry's "queue" field
// back into "which tiered-retry stage did this hop come from" — see
// deadletter.go's decodeDeadLetter, the only caller.
func ParseRetryStage(queue, source string) (stage int, ok bool) {
	prefix := source + RetryQueueSuffix + "."
	if !strings.HasPrefix(queue, prefix) {
		return 0, false
	}
	suffix := queue[len(prefix):]
	if suffix == "" {
		return 0, false
	}
	for _, r := range suffix {
		if r < '0' || r > '9' {
			return 0, false
		}
	}
	n, err := strconv.Atoi(suffix)
	if err != nil || n < 1 {
		return 0, false
	}
	return n, true
}

// ParkingQueueName returns the fixed name of the terminal/parking queue for
// the given source/destination name. Unchanged from cycle 1.
func ParkingQueueName(source string) string { return source + ParkingQueueSuffix }

// ParkingRoutingKey returns the DLXExchange routing key used to route a
// terminally-rejected message into its parking queue. Always identical to
// ParkingQueueName(source). Unchanged from cycle 1.
func ParkingRoutingKey(source string) string { return ParkingQueueName(source) }

// DeclareSourceTopology idempotently declares and binds every queue that
// belongs to one source/destination name under the tiered-retry topology:
// the main queue itself, its len(retryTTLs) ordered retry-stage queues, and
// its parking queue. See doc.go for the full prose specification of every
// argument below; nothing here may change without updating doc.go and every
// other language binding in lockstep.
//
// Safe to call on every Consume call and on every reconnect, and also from
// Publish the first time it publishes to a given destination (the
// "publish-auto-declare race fix", see publisher.go): AMQP queue/exchange/
// binding declaration is idempotent as long as the arguments never change
// across calls, which they never do here (all derived from fixed constants
// plus retryTTLs, which callers must keep consistent — both values and
// length — across processes sharing a broker; see Config.RetryTTLs).
//
// Exported as public API for a caller — e.g. the X-RT harness — to
// pre-declare a source's full topology up front, parity with cycle 1's
// DeclareSourceTopology helper.
//
// Precondition: MainExchange and DLXExchange must already exist on the
// broker the given channel is connected to, or this function's QueueBind
// calls will fail (AMQP NOT_FOUND). In this codebase that precondition is
// always satisfied in practice, because every *amqp.Channel passed here
// comes from a rabbitmq.Connection whose Connect already declares both
// exchanges via declareFixedTopology before any channel is ever handed out
// (connection.go).
//
// # Tiered retry: why the main queue carries no dead-letter arguments
//
// Cycle 1's main queue carried static x-dead-letter-exchange/
// x-dead-letter-routing-key arguments, so a plain nack was enough for
// RabbitMQ's own native dead-lettering to route a failed delivery into the
// one retry queue. Tiered retry breaks this: a queue's dead-letter
// arguments are fixed at declare time and cannot vary per message, so a
// single, static main-queue argument can only ever route to ONE retry
// stage, never to "whichever stage this message's retry_count says it
// should escalate to next." Consequently, in cycle 2 the main queue carries
// NO dead-letter arguments at all, and consumer.go NEVER calls
// Nack/Reject on a main-queue delivery for any outcome — every non-ack
// outcome is instead a single, manual publish to the correct destination
// queue, followed by an Ack of the original delivery (publish-then-ack).
// See consumer.go for the exact decision procedure.
func DeclareSourceTopology(ch *amqp.Channel, source string, retryTTLs []time.Duration) error {
	if _, err := ch.QueueDeclare(source, true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.QueueBind(source, source, MainExchange, false, nil); err != nil {
		return err
	}

	for index, ttl := range retryTTLs {
		stage := index + 1
		stageQueue := RetryStageQueueName(source, stage)
		stageKey := RetryStageRoutingKey(source, stage)
		stageArgs := amqp.Table{
			"x-dead-letter-exchange":    MainExchange,
			"x-dead-letter-routing-key": source,
			"x-message-ttl":             int64(ttl / time.Millisecond),
		}
		if _, err := ch.QueueDeclare(stageQueue, true, false, false, false, stageArgs); err != nil {
			return err
		}
		if err := ch.QueueBind(stageQueue, stageKey, DLXExchange, false, nil); err != nil {
			return err
		}
	}

	parkingQueue := ParkingQueueName(source)
	if _, err := ch.QueueDeclare(parkingQueue, true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.QueueBind(parkingQueue, ParkingRoutingKey(source), DLXExchange, false, nil); err != nil {
		return err
	}

	return nil
}
