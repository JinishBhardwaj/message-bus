package bus

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// Handler processes one delivered Message, after a HandlerRegistry has
// already resolved it as the handler registered for that Message's
// MessageType. Its return value is the sole mechanism by which a caller
// controls the ack/nack/reject outcome of the delivery — see the package
// doc comment (doc.go) for the full contract. In short:
//
//   - nil error            -> Ack
//   - error from Reject(x) -> Reject (poison; no redelivery, dead-lettered)
//   - any other error      -> Nack (transient failure; the provider's own
//     native dead-letter mechanism redelivers it, creating or incrementing
//     Message.DeadLetter on every cycle, subject to the retry budget — see
//     ConsumeOptions below and doc.go sections 1, 2.4, and 4)
//
// Handler MUST respect ctx: if ctx is cancelled while a Handler is running,
// the Handler SHOULD return promptly. If a Handler does not return before
// ctx is cancelled or the delivery is otherwise interrupted (graceful
// shutdown, connection reconnect), a Consumer implementation MUST leave that
// delivery unacknowledged and let the provider's own redelivery mechanics
// take over — this is a plain unacked redelivery, NOT a Nack: it MUST NOT
// increment Message.DeadLetter.RetryCount or create a Message.DeadLetter
// that did not already exist. See doc.go section 1.1 for the full
// interruption-vs-Nack distinction.
type Handler func(ctx context.Context, msg Message) error

// HandlerRegistry is the seam through which Consume dispatches a delivered
// Message to the Handler registered for its MessageType. It is deliberately
// the smallest possible core type for this job (SRP): it knows how to
// register and look up a Handler by a bare message_type FQN string, and
// nothing else — no decoding, no Any-unpacking, no ack/nack/reject
// mechanics.
//
// HandlerRegistry intentionally exposes only this untyped dispatch surface.
// Typed registration (RegisterHandler[T proto.Message], typed.go — a free
// function that computes a message_type FQN from T's descriptor, unpacks
// Message.Payload's Any into a fresh *T — Rejecting with
// "payload_decode_error" on failure — and registers the resulting adapter
// via Register) is layered on top of this exact type without reshaping
// HandlerRegistry or Consume's signature. This is the registry seam Consume
// is built against.
//
// A HandlerRegistry is safe for concurrent use: Register is typically
// called during setup (single-goroutine), and Lookup is called from
// whatever goroutine(s) a Consumer implementation delivers messages on.
type HandlerRegistry struct {
	mu       sync.RWMutex
	handlers map[string]Handler
}

// NewHandlerRegistry returns an empty, ready-to-use *HandlerRegistry.
func NewHandlerRegistry() *HandlerRegistry {
	return &HandlerRegistry{handlers: make(map[string]Handler)}
}

// ErrHandlerAlreadyRegistered is returned by Register when messageType
// already has a Handler registered. Re-registration is deliberately
// rejected rather than silently overwriting: a duplicate registration is
// almost always a caller bug (two components independently registering a
// handler for the same message_type), and silently keeping only the last
// one would hide that bug.
var ErrHandlerAlreadyRegistered = errors.New("bus: handler already registered for message type")

// Register associates handler with messageType — the bare proto FQN
// carried in Message.MessageType (e.g. "acme.billing.v1.InvoiceCreated").
// It returns an error if messageType is empty, handler is nil, or a handler
// is already registered for messageType (see ErrHandlerAlreadyRegistered).
func (r *HandlerRegistry) Register(messageType string, handler Handler) error {
	if messageType == "" {
		return errors.New("bus: message type must not be empty")
	}
	if handler == nil {
		return errors.New("bus: handler must not be nil")
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.handlers[messageType]; exists {
		return fmt.Errorf("%w: %q", ErrHandlerAlreadyRegistered, messageType)
	}
	r.handlers[messageType] = handler
	return nil
}

// Lookup returns the Handler registered for messageType, and whether one
// was found. A Consumer implementation MUST treat "not found" (ok == false)
// as the unregistered_message_type poison condition documented in doc.go:
// Reject, never Nack, and never invoke a Handler for that delivery.
func (r *HandlerRegistry) Lookup(messageType string) (handler Handler, ok bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	handler, ok = r.handlers[messageType]
	return handler, ok
}

// DefaultMaxRetries is the retry budget (doc.go section 2 rule 4) applied
// by Consume when the caller does not supply WithMaxRetries. It is the
// maximum number of dead-letter events — not delivery attempts — a message
// may accumulate (as reflected in the provider-surfaced
// Message.DeadLetter.RetryCount) before Consume converts it to a terminal
// Reject with failure_reason "max_retries_exceeded" instead of invoking
// the Handler again.
const DefaultMaxRetries = 5

// ConsumeOptions holds the tunable behavior of a single Consume call.
// Build one via NewConsumeOptions and zero or more ConsumeOption values
// (e.g. WithMaxRetries); constructing a ConsumeOptions literal directly is
// unnecessary for callers, who should pass ConsumeOption values to Consume
// instead.
type ConsumeOptions struct {
	// MaxRetries is the retry budget described on DefaultMaxRetries and in
	// doc.go section 2 rule 4, evaluated by a Consumer implementation
	// against each incoming message's provider-surfaced
	// Message.DeadLetter.RetryCount (nil DeadLetter counts as 0) before the
	// matched Handler is invoked.
	MaxRetries int
}

// ConsumeOption configures a single Consume call. See WithMaxRetries.
type ConsumeOption func(*ConsumeOptions)

// WithMaxRetries overrides DefaultMaxRetries for one Consume call,
// mirroring this bus's other language bindings' consume(..., max_retries=n)
// keyword argument in idiomatic Go form.
func WithMaxRetries(n int) ConsumeOption {
	return func(o *ConsumeOptions) { o.MaxRetries = n }
}

// NewConsumeOptions returns the ConsumeOptions produced by applying opts on
// top of the default (MaxRetries: DefaultMaxRetries). Consumer
// implementations SHOULD call this at the top of Consume so that every
// implementation defaults identically regardless of provider.
func NewConsumeOptions(opts ...ConsumeOption) ConsumeOptions {
	o := ConsumeOptions{MaxRetries: DefaultMaxRetries}
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// Consumer subscribes to one or more sources and, for every delivered
// Message, dispatches it via registry to the Handler registered for that
// Message's MessageType. Consumer is deliberately the smallest possible
// interface for consumption (ISP): a caller that only ever consumes
// messages depends on Consumer alone, and never sees Publisher or
// Connection methods. Ack/nack/reject mechanics are intentionally NOT
// exposed as separate methods on this interface (e.g. no Ack/Nack/Reject
// methods on a "delivery" type) — they are entirely driven by the
// dispatched Handler's return value, so that every provider implementation
// is LSP-substitutable without callers ever touching a provider-specific
// delivery/acking API.
//
// Consume replaces a single-source, single-Handler subscription model with
// a multi-queue, registry-driven one: one Consume call may subscribe to
// several sources at once, and a single shared registry dispatches every
// delivery — regardless of which source it arrived on — purely by that
// message's MessageType. This is what lets one consuming service register
// handlers for several message types once and subscribe to however many
// underlying queues/topics carry them, without the caller having to
// pre-sort handlers by source.
//
// See the package doc comment (doc.go) for the full, provider-agnostic
// ack/nack/reject/retry/dead-letter contract that every Consumer
// implementation MUST honor identically, regardless of the underlying
// broker.
type Consumer interface {
	// Consume subscribes to every source in sources — a provider-agnostic
	// name for "where messages come from" (e.g. a RabbitMQ queue name, a
	// Kafka topic+consumer-group, a NATS subject) — and, for each delivered
	// Message, looks up registry by that Message's MessageType and invokes
	// the matched Handler, applying the ack/nack/reject outcome documented
	// in doc.go based on the Handler's return value.
	//
	// If registry has no Handler registered for a delivered Message's
	// MessageType, Consume MUST treat that delivery as poison exactly like
	// a decode failure: Reject it directly (failure_reason
	// "unregistered_message_type", doc.go) without ever invoking a Handler
	// for it.
	//
	// opts configures the retry budget and any other per-call behavior via
	// ConsumeOption values (e.g. WithMaxRetries); with no opts, the retry
	// budget defaults to DefaultMaxRetries. An implementation MUST resolve
	// opts via NewConsumeOptions and, before dispatching any given delivery
	// to a Handler, MUST compare that message's provider-surfaced
	// Message.DeadLetter.RetryCount against the resolved MaxRetries per
	// doc.go section 2 rule 4 — converting to a terminal Reject with
	// failure_reason "max_retries_exceeded" instead of dispatching once the
	// budget is exhausted.
	//
	// Consume blocks until ctx is cancelled or an unrecoverable error
	// occurs (e.g. a source does not exist and cannot be created, or the
	// connection cannot be (re)established at all — see the Connection
	// contract in connection.go for what "unrecoverable" excludes:
	// transient connection drops are the implementation's responsibility
	// to recover from without surfacing an error here). On ctx
	// cancellation, Consume MUST return ctx.Err() (or a wrapped form of
	// it) once any in-flight Handler invocation has completed.
	Consume(ctx context.Context, sources []string, registry *HandlerRegistry, opts ...ConsumeOption) error
}

// rejectError marks an error as an explicit poison-message rejection. See
// Reject and IsReject.
type rejectError struct {
	reason string
	err    error
}

func (r *rejectError) Error() string {
	if r.err != nil {
		return r.reason + ": " + r.err.Error()
	}
	return r.reason
}

func (r *rejectError) Unwrap() error { return r.err }

// Reject wraps err (which may be nil) to signal that the Message currently
// being handled is a poison message: it must NOT be redelivered, and must
// instead be routed to the provider's dead-letter mechanism. reason is a
// short, machine-readable string (following the failure_reason vocabulary
// documented in doc.go, e.g. "unregistered_message_type",
// "payload_decode_error") that a Consumer implementation SHOULD propagate
// into the resulting dead_letter's failure_reason when the provider allows
// a caller-supplied reason to override the provider's native one.
//
// A Handler returns Reject(reason, err) instead of a plain error whenever
// it has determined — as opposed to merely encountered a transient
// condition — that no amount of redelivery will let it succeed on this
// message. See the poison-message definition in doc.go for the full list
// of conditions that qualify.
func Reject(reason string, err error) error {
	return &rejectError{reason: reason, err: err}
}

// IsReject reports whether err is (or wraps) an error produced by Reject.
// If it is, reason returns the machine-readable reason supplied to Reject.
// Every Consumer implementation MUST use IsReject (not a provider-specific
// mechanism) to distinguish Reject from a plain Nack-triggering error
// returned by a Handler.
func IsReject(err error) (reason string, ok bool) {
	var re *rejectError
	if errors.As(err, &re) {
		return re.reason, true
	}
	return "", false
}
