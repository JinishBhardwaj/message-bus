package bus

import (
	"context"
	"errors"
	"testing"
)

// fakeBus is a minimal in-memory Publisher+Consumer+Connection used only to
// verify, at compile time and via a couple of smoke tests, that the three
// interfaces are each small enough to implement independently (ISP) and
// that nothing in their signatures leaks a broker-specific type.
type fakeBus struct {
	connected bool
	published []Message
}

func (f *fakeBus) Connect(ctx context.Context) error {
	f.connected = true
	return nil
}

func (f *fakeBus) Close(ctx context.Context) error {
	f.connected = false
	return nil
}

func (f *fakeBus) Publish(ctx context.Context, destination string, msg Message) error {
	if !f.connected {
		return errors.New("not connected")
	}
	f.published = append(f.published, msg)
	return nil
}

// Consume is a simplistic, source-agnostic in-memory stand-in: it doesn't
// actually filter by sources (there is nothing to subscribe to in-memory),
// but it exercises the real registry-driven dispatch contract — an
// unregistered MessageType is treated as dead-lettered, never delivered.
func (f *fakeBus) Consume(ctx context.Context, sources []string, registry *HandlerRegistry, opts ...ConsumeOption) error {
	for _, msg := range f.published {
		handler, ok := registry.Lookup(msg.MessageType)
		if !ok {
			continue // unregistered_message_type: dead-lettered, not redelivered (doc.go)
		}
		if err := handler(ctx, msg); err != nil {
			if _, ok := IsReject(err); ok {
				continue // dead-lettered, not redelivered
			}
			return err // simplistic: surface Nack-triggering errors directly
		}
	}
	<-ctx.Done()
	return ctx.Err()
}

var (
	_ Publisher  = (*fakeBus)(nil)
	_ Consumer   = (*fakeBus)(nil)
	_ Connection = (*fakeBus)(nil)
)

// testMessageType stands in for a concrete proto FQN in these ISP smoke
// tests; this package has zero dependency on any business-message artifact,
// so it deliberately never unpacks Message.Payload — only MessageType-based
// dispatch is exercised here.
const testMessageType = "bus.test.v1.Ping"

// publishOnly demonstrates that a caller can depend on Publisher alone.
func publishOnly(p Publisher) error {
	return p.Publish(context.Background(), "dest", Message{ID: NewMessageID(), MessageType: testMessageType})
}

// consumeOnly demonstrates that a caller can depend on Consumer alone.
func consumeOnly(ctx context.Context, c Consumer) error {
	registry := NewHandlerRegistry()
	if err := registry.Register(testMessageType, func(context.Context, Message) error { return nil }); err != nil {
		return err
	}
	return c.Consume(ctx, []string{"source"}, registry)
}

func TestFakeBus_ImplementsAllThreeInterfacesIndependently(t *testing.T) {
	fb := &fakeBus{}
	if err := fb.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}

	msg := Message{ID: NewMessageID(), MessageType: testMessageType}
	var p Publisher = fb
	if err := p.Publish(context.Background(), "orders.created", msg); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var c Consumer = fb
	received := 0
	registry := NewHandlerRegistry()
	if err := registry.Register(testMessageType, func(_ context.Context, m Message) error {
		received++
		cancel()
		return nil
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	go func() {
		_ = c.Consume(ctx, []string{"orders.created"}, registry)
	}()
	<-ctx.Done()

	if received != 1 {
		t.Fatalf("expected exactly one delivery, got %d", received)
	}

	if err := fb.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Close must be idempotent.
	if err := fb.Close(context.Background()); err != nil {
		t.Fatalf("second Close should be a no-op, got %v", err)
	}
}

func TestPublishOnlyAndConsumeOnly_CompileTimeISP(t *testing.T) {
	fb := &fakeBus{}
	_ = fb.Connect(context.Background())
	if err := publishOnly(fb); err != nil {
		t.Fatalf("publishOnly: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := consumeOnly(ctx, fb); err == nil {
		t.Fatalf("expected ctx.Err() to be surfaced")
	}
}

func TestFakeBus_UnregisteredMessageType_NotDelivered(t *testing.T) {
	fb := &fakeBus{connected: true}
	fb.published = []Message{{ID: NewMessageID(), MessageType: "bus.test.v1.NotRegistered"}}

	registry := NewHandlerRegistry()
	handlerCalled := false
	if err := registry.Register(testMessageType, func(context.Context, Message) error {
		handlerCalled = true
		return nil
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := fb.Consume(ctx, []string{"orders.created"}, registry); err == nil {
		t.Fatalf("expected ctx.Err() to be surfaced")
	}
	if handlerCalled {
		t.Fatalf("handler for a different MessageType must never be invoked")
	}
}
