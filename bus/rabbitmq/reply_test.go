package rabbitmq

import (
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	anypb "google.golang.org/protobuf/types/known/anypb"
	wrapperspb "google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/JinishBhardwaj/message-bus-golang/bus"
)

// These tests exercise ReplyTransport's consumeLoop and pending-slot
// bookkeeping directly, without a live broker: consumeLoop's signature
// (func([...]<-chan amqp.Delivery)) only ever needs a channel of
// amqp.Delivery values this test constructs by hand (via bus.EncodeMessage)
// — it never touches an *amqp.Channel/*amqp.Connection itself. Live-broker
// coverage of ensureQueue's actual QueueDeclare/QueueBind/Consume calls is
// deliberately deferred to the X-RT cross-language round-trip harness, per
// this task's brief.

func encodeReplyBody(t *testing.T, correlationID string) []byte {
	t.Helper()
	// A reply's payload is never actually inspected by consumeLoop (only
	// bus/rpc.go's unpackReply does that, against the decoded Message
	// itself) — but bus.EncodeMessage requires a non-nil Payload, so give
	// it a valid, business-agnostic well-known-type placeholder.
	payload, err := anypb.New(wrapperspb.String("reply"))
	if err != nil {
		t.Fatalf("anypb.New: %v", err)
	}
	msg := bus.Message{
		ID:            bus.NewMessageID(),
		MessageType:   string(payload.MessageName()),
		Payload:       payload,
		CreatedAt:     time.Now().UTC(),
		CorrelationID: correlationID,
	}
	body, err := bus.EncodeMessage(msg)
	if err != nil {
		t.Fatalf("bus.EncodeMessage: %v", err)
	}
	return body
}

func TestReplyTransport_ConsumeLoop_ResolvesPendingSlot(t *testing.T) {
	r := newReplyTransport(nil)

	slot := make(chan bus.Message, 1)
	r.pending["corr-1"] = slot

	deliveries := make(chan amqp.Delivery, 1)
	deliveries <- amqp.Delivery{Body: encodeReplyBody(t, "corr-1")}
	close(deliveries)

	r.consumeLoop(deliveries)

	select {
	case msg := <-slot:
		if msg.CorrelationID != "corr-1" {
			t.Fatalf("resolved message CorrelationID = %q, want %q", msg.CorrelationID, "corr-1")
		}
	default:
		t.Fatalf("expected the pending slot to have been resolved")
	}

	r.mu.Lock()
	_, stillPending := r.pending["corr-1"]
	r.mu.Unlock()
	if stillPending {
		t.Fatalf("expected the resolved slot to be popped from pending (guard against double-resolve)")
	}
}

func TestReplyTransport_ConsumeLoop_DropsUnknownCorrelationSilently(t *testing.T) {
	r := newReplyTransport(nil)
	// No pending slot registered for "unknown" at all.

	deliveries := make(chan amqp.Delivery, 1)
	deliveries <- amqp.Delivery{Body: encodeReplyBody(t, "unknown")}
	close(deliveries)

	done := make(chan struct{})
	go func() {
		r.consumeLoop(deliveries)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("consumeLoop blocked/hung processing a reply with no matching pending slot")
	}
}

func TestReplyTransport_ConsumeLoop_DropsMalformedBodySilently(t *testing.T) {
	r := newReplyTransport(nil)
	slot := make(chan bus.Message, 1)
	r.pending["corr-2"] = slot

	deliveries := make(chan amqp.Delivery, 1)
	deliveries <- amqp.Delivery{Body: []byte("not a valid envelope")}
	close(deliveries)

	done := make(chan struct{})
	go func() {
		r.consumeLoop(deliveries)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("consumeLoop blocked/hung on a malformed reply body")
	}

	select {
	case <-slot:
		t.Fatalf("a malformed reply body must never resolve any pending slot")
	default:
	}
}

func TestReplyTransport_ConsumeLoop_AbandonedSlot_AlreadyReleased_NeverBlocks(t *testing.T) {
	r := newReplyTransport(nil)
	slot := make(chan bus.Message, 1)
	r.pending["corr-3"] = slot
	// Simulate the caller having already released the slot (e.g. its ctx
	// timed out) before the reply arrives.
	r.ReleaseReply("corr-3")

	deliveries := make(chan amqp.Delivery, 1)
	deliveries <- amqp.Delivery{Body: encodeReplyBody(t, "corr-3")}
	close(deliveries)

	done := make(chan struct{})
	go func() {
		r.consumeLoop(deliveries)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("consumeLoop blocked/hung resolving an already-released (abandoned) slot")
	}

	select {
	case <-slot:
		t.Fatalf("an already-released slot must never be resolved")
	default:
	}
}

func TestReplyTransport_ReleaseReply_IdempotentOnUnknownCorrelationID(t *testing.T) {
	r := newReplyTransport(nil)
	// Must not panic, error, or otherwise misbehave for a correlation_id
	// that was never registered.
	r.ReleaseReply("never-registered")
	r.ReleaseReply("never-registered")
}

func TestConnection_ReplyTransport_LazilyCreatedAndCached(t *testing.T) {
	conn := NewConnection(Config{URL: "amqp://unused"})

	if got := conn.replyTransportIfCreated(); got != nil {
		t.Fatalf("expected no ReplyTransport before it is first requested")
	}

	first := conn.replyTransport()
	if first == nil {
		t.Fatalf("expected a non-nil ReplyTransport")
	}
	second := conn.replyTransport()
	if first != second {
		t.Fatalf("expected replyTransport to return the SAME cached instance on every call")
	}

	if got := conn.replyTransportIfCreated(); got != first {
		t.Fatalf("expected replyTransportIfCreated to return the already-created instance")
	}
}
