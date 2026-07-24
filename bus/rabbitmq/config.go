package rabbitmq

import (
	"log/slog"
	"time"
)

// Config configures the RabbitMQ adapter's connection and the small set of
// topology parameters this package intentionally leaves operator-tunable.
// Every other topology detail (exchange names, queue naming convention,
// routing keys) is a fixed constant in this package (see topology.go and
// doc.go) rather than a Config field, specifically so a second language
// binding (e.g. the Python aio-pika adapter) can hardcode/derive identical
// names without needing to receive this Config across a language boundary.
//
// --------------------------------------------------------------------------
// Cycle-2 rebuild: RetryTTL (single duration) -> RetryTTLs (ordered list)
// --------------------------------------------------------------------------
//
// Cycle 1's Config.RetryTTL was a single time.Duration: every source had
// exactly one retry queue with one fixed TTL. Cycle 2's tiered-retry
// topology (topology.go) needs N ordered, escalating TTLs — one per retry
// stage — so RetryTTL is replaced by RetryTTLs []time.Duration, an ORDERED
// list (index 0 == stage 1's TTL, index 1 == stage 2's, ...). len(RetryTTLs)
// (after withDefaults()) is the number of tiered-retry stages, and therefore
// the max_retry_stages value a Consume call's own MaxRetries option MUST
// equal for this topology to behave correctly end to end — see consumer.go's
// package/file doc comment for what this adapter does defensively if a
// caller lets the two diverge.
type Config struct {
	// URL is the AMQP connection URL (e.g.
	// "amqp://guest:guest@localhost:5672/"). Required.
	URL string

	// RetryTTLs overrides DefaultRetryStageTTLs: the ORDERED list of
	// escalating per-stage TTLs (index 0 == stage 1's TTL, etc.) a message
	// waits, at each tiered-retry stage, before RabbitMQ dead-letters it
	// back onto MainExchange for redelivery. Nil (or empty) means "use
	// DefaultRetryStageTTLs". len(RetryTTLs) (after withDefaults()) is this
	// source's number of configured retry stages — the value a Consume
	// call's MaxRetries option MUST equal for the retry-budget check and
	// the tiered-retry topology to agree on when a message is terminally
	// exhausted.
	//
	// Changing this from the default on only one side of a deployment that
	// shares a broker with another language binding does not break
	// correctness (each retry-stage queue's TTL is a per-queue argument the
	// first declarer sets, and RabbitMQ topology declaration is idempotent
	// only when arguments match byte-for-byte — see doc.go) but DOES
	// require every process that might declare this source's topology
	// first to agree on the same ordered list — both its values AND its
	// length — or queue (re)declaration will fail with a 406
	// PRECONDITION_FAILED channel error. Leave at the default unless you
	// have a specific reason not to.
	RetryTTLs []time.Duration

	// ReconnectDelay overrides DefaultReconnectDelay: the fixed backoff
	// between automatic reconnect attempts after the underlying connection
	// drops. Zero means "use DefaultReconnectDelay".
	ReconnectDelay time.Duration

	// Prefetch overrides the consumer QoS prefetch count (how many
	// unacknowledged deliveries RabbitMQ will push to this process at
	// once). Zero or negative means "use DefaultPrefetch". This is a
	// purely local performance knob with no cross-language wire impact.
	Prefetch int

	// Logger is where this adapter logs observability events that the
	// provider-agnostic bus core deliberately does NOT log itself (core
	// stays zero-dependency and merely exposes a flag —
	// Message.DeadLetterMalformed — for an adapter to act on; see
	// consumer.go). Nil means "use slog.Default()".
	//
	// Injected via Config (rather than a package-level global) so callers
	// can supply their own *slog.Logger for testing or to route adapter
	// logs into their own structured-logging pipeline.
	Logger *slog.Logger
}

// DefaultReconnectDelay is the default fixed backoff between reconnect
// attempts when Config.ReconnectDelay is zero.
const DefaultReconnectDelay = 2 * time.Second

// DefaultPrefetch is the default consumer QoS prefetch count when
// Config.Prefetch is zero or negative.
const DefaultPrefetch = 16

// withDefaults returns a copy of cfg with every zero-value tunable field
// replaced by its documented default. RetryTTLs is copied (never aliased)
// so a caller's own backing array is never retained or mutated by this
// package.
func (cfg Config) withDefaults() Config {
	out := cfg
	if len(out.RetryTTLs) == 0 {
		out.RetryTTLs = append([]time.Duration(nil), DefaultRetryStageTTLs...)
	} else {
		out.RetryTTLs = append([]time.Duration(nil), out.RetryTTLs...)
	}
	if out.ReconnectDelay <= 0 {
		out.ReconnectDelay = DefaultReconnectDelay
	}
	if out.Prefetch <= 0 {
		out.Prefetch = DefaultPrefetch
	}
	if out.Logger == nil {
		out.Logger = slog.Default()
	}
	return out
}
