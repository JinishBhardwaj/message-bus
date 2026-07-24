package bus

import (
	"context"
	"errors"
	"testing"
	"time"

	// This test file exercises RegisterHandler[T]/Publish[T] against real
	// generated proto.Message types. It deliberately uses only
	// business-agnostic google.golang.org/protobuf well-known types
	// (wrapperspb) — this package (and this module) has zero dependency on
	// any concrete business message type, per bus/doc.go and go.mod: the
	// generic machinery exercised here (FQN derivation, Any pack/unpack,
	// payload_decode_error on type mismatch, Publish[T] round-trip) is fully
	// demonstrable without importing message-bus-contracts/messages.
	anypb "google.golang.org/protobuf/types/known/anypb"
	wrapperspb "google.golang.org/protobuf/types/known/wrapperspb"
)

const stringValueFQN = "google.protobuf.StringValue"

// fakePublisher is a minimal in-memory Publisher used only to capture the
// exact Message a call to Publish[T] builds, so tests can assert its shape
// without any broker.
type fakePublisher struct {
	destination string
	captured    Message
	err         error
}

func (f *fakePublisher) Publish(ctx context.Context, destination string, msg Message) error {
	if f.err != nil {
		return f.err
	}
	f.destination = destination
	f.captured = msg
	return nil
}

var _ Publisher = (*fakePublisher)(nil)

func TestRegisterHandler_DerivesCorrectFQN(t *testing.T) {
	reg := NewHandlerRegistry()
	if err := RegisterHandler(reg, func(ctx context.Context, msg *wrapperspb.StringValue) error {
		return nil
	}); err != nil {
		t.Fatalf("RegisterHandler: %v", err)
	}

	if _, ok := reg.Lookup(stringValueFQN); !ok {
		t.Fatalf("expected a handler registered under FQN %q, found none", stringValueFQN)
	}
}

func TestRegisterHandler_NilHandler(t *testing.T) {
	reg := NewHandlerRegistry()
	err := RegisterHandler(reg, (func(ctx context.Context, msg *wrapperspb.StringValue) error)(nil))
	if err == nil {
		t.Fatalf("expected an error registering a nil handler")
	}
}

func TestRegisterHandler_DuplicateFQN_ReturnsSeamError(t *testing.T) {
	reg := NewHandlerRegistry()
	noop := func(ctx context.Context, msg *wrapperspb.StringValue) error { return nil }
	if err := RegisterHandler(reg, noop); err != nil {
		t.Fatalf("first RegisterHandler: %v", err)
	}
	err := RegisterHandler(reg, noop)
	if err == nil {
		t.Fatalf("expected duplicate registration to fail")
	}
	if !errors.Is(err, ErrHandlerAlreadyRegistered) {
		t.Fatalf("expected ErrHandlerAlreadyRegistered, got %v", err)
	}
}

func TestTypedHandlerAdapter_UnpacksAnyAndInvokesTypedHandler(t *testing.T) {
	reg := NewHandlerRegistry()

	var received *wrapperspb.StringValue
	if err := RegisterHandler(reg, func(ctx context.Context, msg *wrapperspb.StringValue) error {
		received = msg
		return nil
	}); err != nil {
		t.Fatalf("RegisterHandler: %v", err)
	}

	payload, err := anypb.New(wrapperspb.String("hello"))
	if err != nil {
		t.Fatalf("anypb.New: %v", err)
	}

	handler, ok := reg.Lookup(stringValueFQN)
	if !ok {
		t.Fatalf("expected a handler registered under FQN %q", stringValueFQN)
	}

	envelope := Message{ID: NewMessageID(), MessageType: stringValueFQN, Payload: payload}
	if err := handler(context.Background(), envelope); err != nil {
		t.Fatalf("handler: %v", err)
	}

	if received == nil {
		t.Fatalf("expected the typed handler to have been invoked")
	}
	if received.GetValue() != "hello" {
		t.Fatalf("received.Value = %q, want %q", received.GetValue(), "hello")
	}
}

func TestTypedHandlerAdapter_PayloadDecodeError_OnTypeMismatch(t *testing.T) {
	reg := NewHandlerRegistry()

	called := false
	if err := RegisterHandler(reg, func(ctx context.Context, msg *wrapperspb.StringValue) error {
		called = true
		return nil
	}); err != nil {
		t.Fatalf("RegisterHandler: %v", err)
	}

	// The Any holds a wrapperspb.Int32Value, not a wrapperspb.StringValue: a
	// schema mismatch between producer and consumer, or corrupt bytes inside
	// Any (doc.go section 2 rule 1).
	mismatched, err := anypb.New(wrapperspb.Int32(42))
	if err != nil {
		t.Fatalf("anypb.New: %v", err)
	}

	handler, ok := reg.Lookup(stringValueFQN)
	if !ok {
		t.Fatalf("expected a handler registered under FQN %q", stringValueFQN)
	}

	envelope := Message{ID: NewMessageID(), MessageType: stringValueFQN, Payload: mismatched}
	err = handler(context.Background(), envelope)
	if err == nil {
		t.Fatalf("expected an error unpacking a mismatched Any payload")
	}
	reason, ok := IsReject(err)
	if !ok {
		t.Fatalf("expected a Reject error (terminal poison), got %v", err)
	}
	if reason != "payload_decode_error" {
		t.Fatalf("failure_reason = %q, want %q", reason, "payload_decode_error")
	}
	if called {
		t.Fatalf("the typed handler must not be invoked when Any-unpack fails")
	}
}

func TestTypedHandlerAdapter_PayloadDecodeError_OnAbsentPayload(t *testing.T) {
	reg := NewHandlerRegistry()
	if err := RegisterHandler(reg, func(ctx context.Context, msg *wrapperspb.StringValue) error {
		return nil
	}); err != nil {
		t.Fatalf("RegisterHandler: %v", err)
	}

	handler, ok := reg.Lookup(stringValueFQN)
	if !ok {
		t.Fatalf("expected a handler registered under FQN %q", stringValueFQN)
	}

	envelope := Message{ID: NewMessageID(), MessageType: stringValueFQN}
	err := handler(context.Background(), envelope)
	reason, ok := IsReject(err)
	if !ok {
		t.Fatalf("expected a Reject error for an absent payload, got %v", err)
	}
	if reason != "payload_decode_error" {
		t.Fatalf("failure_reason = %q, want %q", reason, "payload_decode_error")
	}
}

func TestPublish_RoundTrips(t *testing.T) {
	pub := &fakePublisher{}
	msg := wrapperspb.String("ping")

	before := time.Now().UTC()
	if err := Publish(context.Background(), pub, "orders.created", msg); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	after := time.Now().UTC()

	if pub.destination != "orders.created" {
		t.Fatalf("destination = %q, want %q", pub.destination, "orders.created")
	}

	got := pub.captured
	if !IsCanonicalUUID(got.ID) {
		t.Fatalf("expected a canonical UUID Message.ID, got %q", got.ID)
	}
	if got.CreatedAt.Before(before) || got.CreatedAt.After(after) {
		t.Fatalf("CreatedAt = %v, want between %v and %v", got.CreatedAt, before, after)
	}
	if got.MessageType != stringValueFQN {
		t.Fatalf("MessageType = %q, want %q", got.MessageType, stringValueFQN)
	}
	if got.Payload == nil {
		t.Fatalf("expected a non-nil Payload")
	}

	var decoded wrapperspb.StringValue
	if err := got.Payload.UnmarshalTo(&decoded); err != nil {
		t.Fatalf("UnmarshalTo: %v", err)
	}
	if decoded.GetValue() != "ping" {
		t.Fatalf("decoded.Value = %q, want %q", decoded.GetValue(), "ping")
	}
}

func TestPublish_PropagatesPublisherError(t *testing.T) {
	wantErr := errors.New("broker unavailable")
	pub := &fakePublisher{err: wantErr}
	msg := wrapperspb.String("ping")

	err := Publish(context.Background(), pub, "orders.created", msg)
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected the underlying Publisher error to propagate, got %v", err)
	}
}
