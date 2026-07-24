package rabbitmq

import (
	"context"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"google.golang.org/protobuf/proto"
	anypb "google.golang.org/protobuf/types/known/anypb"

	"github.com/JinishBhardwaj/message-bus-golang/bus"
)

// Publisher implements bus.Publisher on top of a *Connection. It has
// exactly one job (SRP): encode a bus.Message as a wire envelope
// (bus/envelope_codec.go) and get it durably onto MainExchange, with
// "destination" used verbatim as the topic routing key. It never dials or
// closes a connection itself — that is Connection's concern
// (connection.go).
//
// Publisher caches a single confirm-mode channel and serializes Publish
// calls behind a mutex, so that each call can wait for that specific
// publish's broker confirmation (see Publish) without tracking a sequence
// number across concurrent in-flight publishes. This trades a small amount
// of throughput for a much simpler, obviously-correct confirmation model;
// callers needing higher publish throughput should use multiple Publisher
// instances sharing one *Connection.
//
// # Cycle-2 rebuild: publish-time auto-declare (the "publish-auto-declare
// # race fix")
//
// Cycle 1's Publisher declared only MainExchange itself; a destination's
// actual queue/binding topology (main/retry/parking queues) was declared
// exclusively by Consumer.Consume — see topology.go's DeclareSourceTopology
// doc comment for the gotcha this created: a Publish call that raced ahead
// of any consumer's own Consume call for that destination had nowhere
// durable to be routed (MainExchange silently drops a message published
// under a routing key no queue is yet bound to).
//
// Cycle 2 closes that race here: Publish now also carries this adapter's
// Config (specifically Config.RetryTTLs, needed to declare the
// tiered-retry topology's per-stage TTLs) and, the FIRST time it publishes
// to a given destination, calls DeclareSourceTopology for it before
// publishing — idempotently and with no sleep/retry loop, exactly the same
// declaration Consumer.Consume already performs for a source. Every
// destination this publisher has already declared once is cached
// (declared) so subsequent publishes to it skip the extra declare
// round-trip.
type Publisher struct {
	conn *Connection
	cfg  Config

	mu       sync.Mutex
	ch       *amqp.Channel
	confirm  chan amqp.Confirmation
	declared map[string]bool
}

var _ bus.Publisher = (*Publisher)(nil)
var _ bus.RPCPublisher = (*Publisher)(nil)
var _ bus.ReplyPublisher = (*Publisher)(nil)

// NewPublisher returns a *Publisher that publishes over conn, using cfg
// (specifically cfg.RetryTTLs) to auto-declare each destination's full
// tiered-retry topology the first time it is published to. conn must have
// had Connect called on it (directly, or it will be called by the time
// Publish is first invoked, per Connection's own contract) before Publish
// can succeed.
func NewPublisher(conn *Connection, cfg Config) *Publisher {
	return &Publisher{conn: conn, cfg: cfg.withDefaults(), declared: make(map[string]bool)}
}

// Publish implements bus.Publisher. See bus/publisher.go for the full
// contract this method MUST honor; in short: a nil return means RabbitMQ
// has confirmed durable acceptance of msg (publisher confirms, not merely
// that the TCP write succeeded), and ctx cancellation before that
// confirmation arrives MUST return ctx.Err().
//
// The first time this Publisher publishes to a given destination, it first
// (idempotently) declares that destination's full tiered-retry topology —
// see this type's doc comment.
func (p *Publisher) Publish(ctx context.Context, destination string, msg bus.Message) error {
	if msg.ID == "" {
		msg.ID = bus.NewMessageID()
	}
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = time.Now().UTC()
	}

	body, err := bus.EncodeMessage(msg)
	if err != nil {
		return err
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	ch, confirm, err := p.channel(ctx)
	if err != nil {
		return err
	}

	if !p.declared[destination] {
		if err := DeclareSourceTopology(ch, destination, p.cfg.RetryTTLs); err != nil {
			return err
		}
		p.declared[destination] = true
	}

	return p.publishOnChannel(ctx, ch, confirm, destination, msg, body)
}

// PublishReply implements bus.ReplyPublisher (Decision E, PY-RPC mirror):
// publishes an RPC reply directly to MainExchange under destination — a
// caller's bus.ReplyTransport.ReplyDestination() value — WITHOUT this
// adapter's ordinary per-destination topology auto-declare (unlike
// Publish): destination here always names an already-existing,
// caller-owned exclusive/auto-delete reply queue (see reply.go), which this
// responder does not own and must never attempt to (re)declare — doing so
// under this adapter's own durable, argument-free main-queue shape would be
// a hard AMQP protocol error (a queue argument mismatch against the
// caller's exclusive/auto-delete queue of the same name), not a harmless
// no-op.
func (p *Publisher) PublishReply(ctx context.Context, destination string, msg bus.Message) error {
	if msg.ID == "" {
		msg.ID = bus.NewMessageID()
	}
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = time.Now().UTC()
	}

	body, err := bus.EncodeMessage(msg)
	if err != nil {
		return err
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	ch, confirm, err := p.channel(ctx)
	if err != nil {
		return err
	}

	return p.publishOnChannel(ctx, ch, confirm, destination, msg, body)
}

// ReplyDestination implements bus.ReplyTransport: delegates to this
// Publisher's *Connection's single, shared *ReplyTransport (Decision E: one
// exclusive, auto-delete reply queue per CONNECTION, not per Publisher).
func (p *Publisher) ReplyDestination(ctx context.Context) (string, error) {
	return p.conn.replyTransport().ReplyDestination(ctx)
}

// RegisterReply implements bus.ReplyTransport: delegates to this
// Publisher's *Connection's shared *ReplyTransport.
func (p *Publisher) RegisterReply(ctx context.Context, correlationID string) (<-chan bus.Message, error) {
	return p.conn.replyTransport().RegisterReply(ctx, correlationID)
}

// ReleaseReply implements bus.ReplyTransport: delegates to this Publisher's
// *Connection's shared *ReplyTransport, if one has already been created (it
// always has been, by the time this is called — see
// Connection.replyTransportIfCreated). Deliberately synchronous, matching
// the interface method it implements.
func (p *Publisher) ReleaseReply(correlationID string) {
	if rt := p.conn.replyTransportIfCreated(); rt != nil {
		rt.ReleaseReply(correlationID)
	}
}

// publishOnChannel is the shared tail end of Publish/PublishReply: build
// the amqp.Publishing from msg/body, publish it to MainExchange under
// destination on ch, and wait for the broker's confirmation. Held under
// p.mu by the caller.
func (p *Publisher) publishOnChannel(ctx context.Context, ch *amqp.Channel, confirm chan amqp.Confirmation, destination string, msg bus.Message, body []byte) error {
	pub := amqp.Publishing{
		ContentType:  ContentType,
		DeliveryMode: amqp.Persistent,
		MessageId:    msg.ID,
		Timestamp:    msg.CreatedAt,
		Body:         body,
	}
	if msg.CorrelationID != "" {
		pub.CorrelationId = msg.CorrelationID
	}
	if len(msg.Headers) > 0 {
		headers, err := encodeAMQPHeaders(msg.Headers)
		if err != nil {
			return err
		}
		pub.Headers = headers
	}

	if err := ch.PublishWithContext(ctx, MainExchange, destination, false, false, pub); err != nil {
		p.invalidate()
		return err
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case conf, ok := <-confirm:
		if !ok {
			p.invalidate()
			return ErrNotConnected
		}
		if !conf.Ack {
			return &nackedPublishError{destination: destination}
		}
		return nil
	}
}

// channel returns the cached confirm-mode channel, (re)creating it via the
// Connection if necessary. Held under p.mu by the caller. A freshly
// (re)created channel also resets the declared-destinations cache, since a
// new channel implies a new underlying connection (or at least an
// unverified one) that may not have this adapter's earlier declarations
// applied.
func (p *Publisher) channel(ctx context.Context) (*amqp.Channel, chan amqp.Confirmation, error) {
	if p.ch != nil {
		return p.ch, p.confirm, nil
	}

	ch, err := p.conn.WaitForChannel(ctx)
	if err != nil {
		return nil, nil, err
	}
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		return nil, nil, err
	}
	confirm := ch.NotifyPublish(make(chan amqp.Confirmation, 1))

	p.ch = ch
	p.confirm = confirm
	p.declared = make(map[string]bool)
	return ch, confirm, nil
}

// invalidate drops the cached channel (and declared-destinations cache) so
// the next Publish call obtains a fresh one via the Connection (which
// itself transparently waits out any in-progress reconnect) and
// re-declares each destination's topology on it. Held under p.mu by the
// caller.
func (p *Publisher) invalidate() {
	if p.ch != nil {
		_ = p.ch.Close()
	}
	p.ch = nil
	p.confirm = nil
	p.declared = make(map[string]bool)
}

// encodeAMQPHeaders serializes each google.protobuf.Any header value to raw
// bytes, the only representation AMQP's header table can carry for an
// arbitrary typed proto value. This is a best-effort mirror only for
// out-of-band broker tooling (e.g. management-UI header inspection): no
// code in this package ever reads this AMQP-native header table back to
// reconstruct a Message — decode always re-derives Message.Headers from the
// envelope body via bus.DecodeMessage. Mirrors the Python adapter's
// messagebus.rabbitmq.publisher._encode_amqp_headers.
func encodeAMQPHeaders(headers map[string]*anypb.Any) (amqp.Table, error) {
	table := make(amqp.Table, len(headers))
	for k, v := range headers {
		if v == nil {
			continue
		}
		b, err := proto.Marshal(v)
		if err != nil {
			return nil, err
		}
		table[k] = b
	}
	return table, nil
}

// nackedPublishError reports that RabbitMQ itself explicitly nacked a
// publish (e.g. an internal broker error, or a resource alarm) rather than
// confirming it. Per bus/publisher.go, this is a non-nil Publish return —
// the caller may safely retry with the same msg.
type nackedPublishError struct{ destination string }

func (e *nackedPublishError) Error() string {
	return "rabbitmq: broker nacked publish to destination " + e.destination
}
