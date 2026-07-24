package bus

import (
	"time"

	anypb "google.golang.org/protobuf/types/known/anypb"
)

// Message is the provider-agnostic representation of a single bus message,
// used by callers of Publisher and Consumer. It wraps exactly the fields
// carried by the cycle-2 protobuf envelope contract
// (github.com/JinishBhardwaj/message-bus-contracts/envelope,
// messagebus.envelope.v1.Envelope) plus nothing else — Message MUST NOT
// reference any broker-specific type (no amqp091-go, no Kafka client types,
// etc.) and MUST NOT reference any concrete business message type (that
// artifact is message-bus-business-messages, which this package has zero
// dependency on) — that is the whole point of this package sitting above
// bus/rabbitmq et al. and depending only on the envelope contract.
//
// Message is a plain data holder (SRP): converting Message to/from the wire
// protobuf bytes is the job of the envelope codec (see envelope_codec.go),
// not of Message itself, and moving bytes over a broker connection is the
// job of a Publisher/Consumer implementation, not of Message.
//
// Payload and Headers deliberately expose *anypb.Any as-is rather than some
// bespoke wrapper: Any is itself the generic, business-agnostic slot the
// envelope contract defines (its type_url already self-describes the boxed
// concrete type), so there is nothing to gain by re-wrapping it, and hiding
// it would only get in the way of the typed registration/publish helpers
// (RegisterHandler[T], Publish[T], both in typed.go) layered on top of this
// exact shape. What Message does NOT do is leak any *generated* business
// type — Any stays opaque until something with knowledge of a concrete
// proto.Message type unpacks it.
type Message struct {
	// ID uniquely identifies this logical message. It MUST be a canonical
	// lowercase-hyphenated UUID string, and MUST remain stable across
	// redeliveries of the same logical message. If empty when handed to a
	// Publisher, an implementation MAY generate one (e.g. via
	// NewMessageID); core does not enforce this. Mirrors the envelope
	// contract's `id` field (cycle-1's `message_id`, renamed for brevity now
	// that it lives in a typed proto message).
	ID string

	// Provider is a free-text identifier of the producing service.
	// Optional. Mirrors the envelope contract's `provider` field (cycle-1's
	// `producer`).
	Provider string

	// CreatedAt is the time the message was created by the producer, in
	// UTC. The envelope codec is responsible for converting this to/from
	// the envelope contract's `created_at` (google.protobuf.Timestamp).
	CreatedAt time.Time

	// MessageType is the fully-qualified proto message name of whatever is
	// boxed inside Payload (e.g. "acme.billing.v1.InvoiceCreated"). This is
	// the typed-dispatch key a HandlerRegistry (consumer.go) uses to route
	// a decoded Message to the correct registered Handler — see
	// HandlerRegistry.Lookup and the "unregistered_message_type"
	// failure_reason in doc.go. It supersedes cycle-1's content_type; see
	// doc.go for the full retirement rationale.
	MessageType string

	// Payload is the application/business payload, boxed in a
	// google.protobuf.Any. Its concrete type is opaque to this package —
	// unpacking Any into a concrete type is the job of a typed handler
	// registration/dispatch layer built on top of HandlerRegistry, never of
	// bus core itself (docs: envelope DESIGN.md Section 5, "zero business
	// types"). The bus core never inspects or validates its internal shape.
	Payload *anypb.Any

	// ReplyTo is the destination (routing key / topic / subject —
	// provider-agnostic term) an RPC handler should publish its response
	// to. Empty means "no reply expected" (fire-and-forget). New relative
	// to the cycle-1 JSON envelope, which had no RPC concept.
	ReplyTo string

	// CorrelationID is a caller-supplied identifier correlating related
	// messages (most commonly an RPC request and its response). Optional.
	CorrelationID string

	// Headers is free-form application-level metadata. Keys are strings;
	// values are google.protobuf.Any, so a header can carry a typed proto
	// value directly rather than being forced through a string encoding
	// (this widens cycle-1's string->string headers map). A nil map and an
	// empty map are equivalent and MUST be treated identically by
	// consumers. This is not the place for broker/bus plumbing metadata —
	// that is DeadLetter.
	Headers map[string]*anypb.Any

	// DeadLetter is non-nil only for messages that have already been
	// through at least one dead-letter/retry cycle on some provider. It is
	// the provider-agnostic surface carrying the tiered-retry-stage
	// contract (see DeadLetter below), and is how dead-letter/retry history
	// is surfaced to a Handler — see the Consumer/Handler contract in
	// doc.go.
	DeadLetter *DeadLetter

	// DeadLetterMalformed is non-empty only when the wire envelope carried
	// a dead_letter sub-message that failed to decode (e.g. missing a
	// required sub-field such as retry_count or death_at). In that case
	// DeadLetter is nil (treated as absent) and this field carries a
	// description of what was wrong, which the caller (typically a
	// provider adapter) MUST log. This is a deliberately soft failure: it
	// never fails the overall Message decode — see DecodeMessage in
	// envelope_codec.go.
	DeadLetterMalformed string
}

// DeadLetter is the provider-agnostic dead-letter/retry metadata attached to
// a Message that has been dead-lettered and redelivered at least once. It
// mirrors the envelope contract's DeadLetter message exactly. No
// provider-specific field (e.g. RabbitMQ's x-death) may appear here or
// anywhere in this package; translating a provider's native retry/DLQ
// metadata into this shape is the adapter's job.
type DeadLetter struct {
	// RetryCount is the number of times this message has been
	// dead-lettered and redelivered. Starts at 1 the first time a message
	// is dead-lettered, and is created/incremented on every subsequent
	// dead-letter cycle (doc.go section 1) — never withheld until some
	// terminal/final attempt. RetryCount is always provider-surfaced: an
	// adapter derives it from the broker's own native retry/dead-letter
	// metadata on every delivery, never hand-maintained as a private
	// counter by core or by a Consumer implementation. See
	// ConsumeOptions.MaxRetries (consumer.go) and doc.go section 2 rule 4
	// for how this field drives the retry budget.
	RetryCount int

	// OriginalRoutingKey is the queue/topic/subject the message was
	// originally published to, before any dead-letter redirection.
	OriginalRoutingKey string

	// FailureReason is a short, machine-readable reason the message was
	// most recently dead-lettered (e.g. "rejected", "max_retries_exceeded",
	// "unregistered_message_type"). See doc.go for the full vocabulary core
	// itself relies on.
	FailureReason string

	// DeathAt is the timestamp of the most recent dead-letter event, UTC.
	DeathAt time.Time

	// History is an optional, ordered (oldest first) list of every
	// dead-letter event this message has been through. It may be nil or
	// empty even when RetryCount > 1, if the provider/adapter does not
	// track full history.
	History []DeadLetterEvent

	// RetryStage is the 1-indexed tiered-retry stage this message is
	// currently associated with: the stage whose retry queue it was most
	// recently sent to. See doc.go and the envelope contract's DESIGN.md
	// Section 2 for the full tiered-retry-stage contract this field
	// expresses; the actual retry-queue topology that produces this value
	// is a provider adapter's concern, not core's.
	RetryStage int

	// MaxRetryStages is the total number of tiered-retry stages configured
	// for this message's source at the time it was last dead-lettered.
	// Carried per-event (not assumed to be a fixed global constant) because
	// different sources on the same bus MAY be configured with different
	// numbers of stages. A message is at its terminal stage when
	// RetryStage >= MaxRetryStages.
	MaxRetryStages int
}

// DeadLetterEvent is one entry in DeadLetter.History: the envelope contract
// specifies each history entry carries only failure_reason and death_at (no
// retry_count/original_routing_key, those are per-message, not per-event).
type DeadLetterEvent struct {
	FailureReason string
	DeathAt       time.Time
}
