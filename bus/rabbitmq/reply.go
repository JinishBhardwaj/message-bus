package rabbitmq

import (
	"context"
	"sync"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/JinishBhardwaj/message-bus-golang/bus"
)

// ReplyTransport implements bus.ReplyTransport (Decision E, PY-RPC mirror):
// ONE exclusive, auto-delete reply queue per *Connection — lazily declared
// on first use and bound to MainExchange under its own broker-assigned name
// as an exact-match routing key — reused across every bus.Call any
// *Publisher sharing that connection makes. CorrelationID disambiguates
// concurrent in-flight calls; each gets its own reply slot (a size-1
// buffered chan bus.Message) that this type's single shared reply-consumer
// resolves by CorrelationID. An abandoned/timed-out call can never stall
// that shared consumer: resolving a slot is a plain, non-blocking map
// lookup plus a guarded, non-blocking channel send — never able to block or
// panic the consumer's delivery-handling loop.
//
// Satisfies bus.ReplyTransport structurally (Go interfaces are always
// structural); bus core (bus/rpc.go) knows nothing about amqp091-go,
// exclusive queues, or MainExchange — everything broker-specific lives
// here, per this package's own DIP boundary.
//
// --------------------------------------------------------------------------
// Why the reply queue is bound to MainExchange under its own name
// --------------------------------------------------------------------------
//
// Binding the exclusive reply queue to MainExchange (the same topic
// exchange every ordinary Publish call publishes to) with its own
// broker-assigned name as the exact-match routing key means Message.ReplyTo
// is just an ordinary destination string, symmetric with every other
// destination/routing-key concept this package already has — a responder's
// reply is an ordinary publish to a routing key, not a special AMQP
// default-exchange path. The one thing a responder's publish MUST NOT do is
// attempt to (re)declare a queue under that name (this queue's
// exclusive/auto-delete shape would collide, at the AMQP protocol level,
// with the durable, argument-free main-queue shape Publisher.Publish's
// auto-declare would otherwise try to declare for an unrecognized
// destination) — see Publisher.PublishReply, the dedicated, non-declaring
// publish path this adapter uses for every RPC reply instead.
type ReplyTransport struct {
	conn *Connection

	mu       sync.Mutex
	ch       *amqp.Channel
	queue    amqp.Queue
	declared bool
	pending  map[string]chan bus.Message
}

var _ bus.ReplyTransport = (*ReplyTransport)(nil)

// newReplyTransport returns a *ReplyTransport bound to conn. Exactly one
// instance exists per *Connection — see Connection.replyTransport, which
// lazily creates and caches it.
func newReplyTransport(conn *Connection) *ReplyTransport {
	return &ReplyTransport{conn: conn, pending: make(map[string]chan bus.Message)}
}

// ReplyDestination implements bus.ReplyTransport. Returns this transport's
// shared reply queue's name, declaring and binding it (idempotently, on
// first call only) if necessary.
func (r *ReplyTransport) ReplyDestination(ctx context.Context) (string, error) {
	if err := r.ensureQueue(ctx); err != nil {
		return "", err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.queue.Name, nil
}

// RegisterReply implements bus.ReplyTransport. Reserves a reply slot for
// correlationID: a fresh, SIZE-1 BUFFERED channel that this transport's
// consumeLoop resolves via a single, guarded, non-blocking send. MUST be
// called (and its returned channel fully registered) before the
// corresponding request is published — see bus.ReplyTransport.RegisterReply
// for the full contract.
func (r *ReplyTransport) RegisterReply(ctx context.Context, correlationID string) (<-chan bus.Message, error) {
	if err := r.ensureQueue(ctx); err != nil {
		return nil, err
	}
	slot := make(chan bus.Message, 1)
	r.mu.Lock()
	r.pending[correlationID] = slot
	r.mu.Unlock()
	return slot, nil
}

// ReleaseReply implements bus.ReplyTransport. Idempotent; deliberately
// synchronous and non-blocking (a plain map delete under a mutex) — see
// bus.ReplyTransport.ReleaseReply for why this must stay this way.
func (r *ReplyTransport) ReleaseReply(correlationID string) {
	r.mu.Lock()
	delete(r.pending, correlationID)
	r.mu.Unlock()
}

// ensureQueue idempotently declares and binds this transport's exclusive,
// auto-delete reply queue and starts its single shared reply-consumer, the
// first time it is needed (from either ReplyDestination or RegisterReply).
// Safe to call repeatedly and concurrently.
func (r *ReplyTransport) ensureQueue(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.declared {
		return nil
	}

	ch, err := r.conn.WaitForChannel(ctx)
	if err != nil {
		return err
	}

	// durable=false, autoDelete=true, exclusive=true, noWait=false: an
	// ephemeral queue scoped to this one connection's lifetime, named by
	// the broker (empty name argument).
	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		_ = ch.Close()
		return err
	}
	// Exact-match routing key == the queue's own broker-assigned name —
	// see this type's doc comment for why.
	if err := ch.QueueBind(q.Name, q.Name, MainExchange, false, nil); err != nil {
		_ = ch.Close()
		return err
	}
	// autoAck=true, exclusive=true: this queue is never redelivered/retried
	// (it is torn down with the connection), so there is nothing to
	// manually ack — mirrors the Python adapter's
	// `message.process(ignore_processed=True)`, which always acks.
	deliveries, err := ch.Consume(q.Name, "", true, true, false, false, nil)
	if err != nil {
		_ = ch.Close()
		return err
	}

	r.ch = ch
	r.queue = q
	r.declared = true

	go r.consumeLoop(deliveries)
	go r.watchClose(ch)

	return nil
}

// watchClose marks this transport's queue as no-longer-declared once its
// channel dies (connection drop, or the broker closing the channel out from
// under it), so the next ensureQueue call transparently redeclares a fresh
// reply queue on a new channel — mirroring Connection/Publisher/Consumer's
// own reconnect-transparency in this package. In-flight reply slots
// registered against the dead queue simply never resolve and are left to
// the caller's own ctx-driven RPCTimeoutError, exactly like any other
// abandoned call.
func (r *ReplyTransport) watchClose(ch *amqp.Channel) {
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	<-closed
	r.mu.Lock()
	if r.ch == ch {
		r.declared = false
		r.ch = nil
	}
	r.mu.Unlock()
}

// consumeLoop is the single shared reply-consumer: decodes each incoming
// envelope and resolves whichever pending slot matches its CorrelationID —
// or drops it silently (never blocks, never panics) if no such slot exists,
// which is exactly the case for an already abandoned/timed-out/released
// call. A malformed reply body (one that fails to decode as a valid
// envelope) is likewise dropped silently: there is no CorrelationID to
// correlate it against, so there is nothing else safe to do with it.
func (r *ReplyTransport) consumeLoop(deliveries <-chan amqp.Delivery) {
	for d := range deliveries {
		msg, err := bus.DecodeMessage(d.Body)
		if err != nil {
			continue
		}

		r.mu.Lock()
		slot, ok := r.pending[msg.CorrelationID]
		if ok {
			// Pop immediately (guard against a second delivery somehow
			// matching the same, already-resolved correlation_id) — this is
			// what makes the subsequent send provably non-blocking: exactly
			// one send is ever attempted per registered slot.
			delete(r.pending, msg.CorrelationID)
		}
		r.mu.Unlock()
		if !ok {
			continue
		}

		// The slot is a fresh, size-1 buffered channel with nothing else
		// ever sent into it, so this send can never block — the select's
		// default case is defense-in-depth only, never expected to trigger.
		select {
		case slot <- msg:
		default:
		}
	}
}
