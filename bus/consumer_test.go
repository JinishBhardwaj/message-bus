package bus

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestReject_IsReject(t *testing.T) {
	underlying := errors.New("boom")

	tests := []struct {
		name       string
		err        error
		wantReject bool
		wantReason string
	}{
		{
			name:       "plain error is not a reject",
			err:        underlying,
			wantReject: false,
		},
		{
			name:       "nil error is not a reject",
			err:        nil,
			wantReject: false,
		},
		{
			name:       "Reject with reason and wrapped error",
			err:        Reject("invalid_payload", underlying),
			wantReject: true,
			wantReason: "invalid_payload",
		},
		{
			name:       "Reject with nil underlying error",
			err:        Reject("payload_decode_error", nil),
			wantReject: true,
			wantReason: "payload_decode_error",
		},
		{
			name:       "Reject wrapped by fmt.Errorf %w is still detected",
			err:        fmt.Errorf("outer context: %w", Reject("decode_error", underlying)),
			wantReject: true,
			wantReason: "decode_error",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			reason, ok := IsReject(tc.err)
			if ok != tc.wantReject {
				t.Fatalf("IsReject(%v) ok = %v, want %v", tc.err, ok, tc.wantReject)
			}
			if ok && reason != tc.wantReason {
				t.Fatalf("IsReject(%v) reason = %q, want %q", tc.err, reason, tc.wantReason)
			}
		})
	}
}

func TestReject_ErrorString_IncludesUnderlying(t *testing.T) {
	err := Reject("decode_error", errors.New("bad json"))
	if got := err.Error(); got != "decode_error: bad json" {
		t.Fatalf("Error() = %q, want %q", got, "decode_error: bad json")
	}

	noUnderlying := Reject("payload_decode_error", nil)
	if got := noUnderlying.Error(); got != "payload_decode_error" {
		t.Fatalf("Error() = %q, want %q", got, "payload_decode_error")
	}
}

func TestReject_Unwrap(t *testing.T) {
	underlying := errors.New("root cause")
	err := Reject("decode_error", underlying)
	if !errors.Is(err, underlying) {
		t.Fatalf("expected errors.Is to find the wrapped underlying error")
	}
}

// compileTimeHandlerCheck exists purely to document/enforce, at compile
// time, that Handler has the exact signature callers are expected to
// implement.
var _ Handler = func(ctx context.Context, msg Message) error { return nil }

// compileTimeConsumerSignatureCheck exists purely to document/enforce, at
// compile time, that Consumer.Consume has the exact multi-source,
// registry-driven signature this cycle's core establishes: no single
// Handler passed directly, no single source string. Written as a method
// expression (rather than a bound method value on some Consumer value) so
// this is a pure compile-time signature check with no runtime receiver
// needed.
var _ func(Consumer, context.Context, []string, *HandlerRegistry, ...ConsumeOption) error = Consumer.Consume

func TestHandlerRegistry_RegisterAndLookup(t *testing.T) {
	r := NewHandlerRegistry()
	called := false
	h := func(ctx context.Context, msg Message) error { called = true; return nil }

	if err := r.Register("acme.billing.v1.InvoiceCreated", h); err != nil {
		t.Fatalf("Register: %v", err)
	}

	got, ok := r.Lookup("acme.billing.v1.InvoiceCreated")
	if !ok {
		t.Fatalf("expected Lookup to find the registered handler")
	}
	if err := got(context.Background(), Message{}); err != nil {
		t.Fatalf("unexpected error invoking looked-up handler: %v", err)
	}
	if !called {
		t.Fatalf("expected the exact registered handler to have been invoked")
	}

	if _, ok := r.Lookup("acme.billing.v1.Nonexistent"); ok {
		t.Fatalf("expected Lookup to report not-found for an unregistered message type")
	}
}

func TestHandlerRegistry_Register_Validation(t *testing.T) {
	r := NewHandlerRegistry()
	noop := func(context.Context, Message) error { return nil }

	if err := r.Register("", noop); err == nil {
		t.Fatalf("expected error for empty message type")
	}
	if err := r.Register("acme.billing.v1.InvoiceCreated", nil); err == nil {
		t.Fatalf("expected error for nil handler")
	}
}

func TestHandlerRegistry_Register_DuplicateRejected(t *testing.T) {
	r := NewHandlerRegistry()
	noop := func(context.Context, Message) error { return nil }

	if err := r.Register("acme.billing.v1.InvoiceCreated", noop); err != nil {
		t.Fatalf("first Register: %v", err)
	}
	err := r.Register("acme.billing.v1.InvoiceCreated", noop)
	if err == nil {
		t.Fatalf("expected error re-registering the same message type")
	}
	if !errors.Is(err, ErrHandlerAlreadyRegistered) {
		t.Fatalf("expected errors.Is(err, ErrHandlerAlreadyRegistered), got %v", err)
	}
}

func TestHandlerRegistry_Concurrent(t *testing.T) {
	// Smoke-tests HandlerRegistry's documented safe-for-concurrent-use
	// contract: concurrent Lookup calls (the read path a Consumer
	// implementation exercises per-delivery) must never race with each
	// other or with a prior Register.
	r := NewHandlerRegistry()
	const n = 50
	for i := 0; i < n; i++ {
		mt := fmt.Sprintf("bus.test.v1.Type%d", i)
		if err := r.Register(mt, func(context.Context, Message) error { return nil }); err != nil {
			t.Fatalf("Register(%q): %v", mt, err)
		}
	}

	done := make(chan struct{})
	for i := 0; i < n; i++ {
		go func(i int) {
			defer func() { done <- struct{}{} }()
			mt := fmt.Sprintf("bus.test.v1.Type%d", i)
			if _, ok := r.Lookup(mt); !ok {
				t.Errorf("Lookup(%q): expected found", mt)
			}
		}(i)
	}
	for i := 0; i < n; i++ {
		<-done
	}
}

func TestNewConsumeOptions_Defaults(t *testing.T) {
	got := NewConsumeOptions()
	if got.MaxRetries != DefaultMaxRetries {
		t.Fatalf("NewConsumeOptions() MaxRetries = %d, want DefaultMaxRetries (%d)", got.MaxRetries, DefaultMaxRetries)
	}
	if DefaultMaxRetries != 5 {
		t.Fatalf("DefaultMaxRetries = %d, want 5 (must mirror the Python binding's consume(max_retries=5) default)", DefaultMaxRetries)
	}
}

func TestNewConsumeOptions_WithMaxRetries(t *testing.T) {
	tests := []struct {
		name string
		opts []ConsumeOption
		want int
	}{
		{
			name: "no opts uses default",
			opts: nil,
			want: DefaultMaxRetries,
		},
		{
			name: "WithMaxRetries overrides default",
			opts: []ConsumeOption{WithMaxRetries(3)},
			want: 3,
		},
		{
			name: "WithMaxRetries(0) means the incoming dead_letter.retry_count " +
				"(>= 0) is always at/over budget, i.e. never retry",
			opts: []ConsumeOption{WithMaxRetries(0)},
			want: 0,
		},
		{
			name: "last WithMaxRetries wins when supplied multiple times",
			opts: []ConsumeOption{WithMaxRetries(3), WithMaxRetries(10)},
			want: 10,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := NewConsumeOptions(tc.opts...)
			if got.MaxRetries != tc.want {
				t.Fatalf("NewConsumeOptions(...).MaxRetries = %d, want %d", got.MaxRetries, tc.want)
			}
		})
	}
}

// retryBudgetFakeBus is a minimal Consumer used only to verify, at the
// contract level, that the retry-budget semantics documented in doc.go
// section 2 rule 4 and section 4 are what a caller actually observes:
// dead_letter is populated/incremented on every Nack (never withheld until
// a terminal attempt), retry_count is read from the incoming message (never
// hand-maintained), and the budget is enforced before the Handler runs.
type retryBudgetFakeBus struct{}

// deliver simulates a Consumer implementation's per-delivery decision
// documented in doc.go: check the incoming message's DeadLetter.RetryCount
// against the resolved budget before invoking handler at all; on a plain
// error from handler, produce (or increment) DeadLetter as a new delivery.
func (retryBudgetFakeBus) deliver(ctx context.Context, msg Message, handler Handler, opts ...ConsumeOption) (Message, error) {
	o := NewConsumeOptions(opts...)

	retryCount := 0
	if msg.DeadLetter != nil {
		retryCount = msg.DeadLetter.RetryCount
	}
	if retryCount >= o.MaxRetries {
		return msg, Reject("max_retries_exceeded", nil)
	}

	err := handler(ctx, msg)
	if err == nil {
		return msg, nil
	}
	if reason, ok := IsReject(err); ok {
		return msg, Reject(reason, err)
	}

	// Nack: this IS a dead-letter event. dead_letter is created/incremented
	// here, on every cycle, not withheld until some terminal ceiling.
	next := msg
	next.DeadLetter = &DeadLetter{
		RetryCount:         retryCount + 1,
		OriginalRoutingKey: "orders.created",
		FailureReason:      "handler_error",
	}
	return next, err
}

func TestRetryBudget_DeadLetterPopulatesAndIncrementsAcrossCycle(t *testing.T) {
	fb := retryBudgetFakeBus{}
	msg := Message{ID: NewMessageID()}
	handler := func(ctx context.Context, m Message) error { return errors.New("transient") }

	// First Nack: no prior DeadLetter, must be created with RetryCount 1
	// (not withheld/absent) immediately.
	msg, err := fb.deliver(context.Background(), msg, handler)
	if err == nil {
		t.Fatalf("expected Nack-triggering error, got nil")
	}
	if _, ok := IsReject(err); ok {
		t.Fatalf("plain handler error must not be a Reject")
	}
	if msg.DeadLetter == nil || msg.DeadLetter.RetryCount != 1 {
		t.Fatalf("after first Nack, DeadLetter = %+v, want non-nil with RetryCount 1", msg.DeadLetter)
	}

	// Second Nack: RetryCount must increment, still well under the default
	// budget, still present (never withheld).
	msg, err = fb.deliver(context.Background(), msg, handler)
	if err == nil || msg.DeadLetter == nil || msg.DeadLetter.RetryCount != 2 {
		t.Fatalf("after second Nack, DeadLetter = %+v err = %v, want RetryCount 2 and non-nil error", msg.DeadLetter, err)
	}
}

func TestRetryBudget_CeilingConvertsToTerminalRejectBeforeHandlerRuns(t *testing.T) {
	fb := retryBudgetFakeBus{}
	handlerCalled := false
	handler := func(ctx context.Context, m Message) error {
		handlerCalled = true
		return errors.New("should never run")
	}

	atCeiling := Message{
		ID: NewMessageID(),
		DeadLetter: &DeadLetter{
			RetryCount:         DefaultMaxRetries,
			OriginalRoutingKey: "orders.created",
			FailureReason:      "handler_error",
		},
	}

	_, err := fb.deliver(context.Background(), atCeiling, handler)
	if handlerCalled {
		t.Fatalf("Handler MUST NOT be invoked once retry_count >= max_retries")
	}
	reason, ok := IsReject(err)
	if !ok {
		t.Fatalf("expected a terminal Reject once the retry budget is exhausted, got %v", err)
	}
	if reason != "max_retries_exceeded" {
		t.Fatalf("failure_reason = %q, want %q", reason, "max_retries_exceeded")
	}
}

func TestRetryBudget_CustomMaxRetriesHonored(t *testing.T) {
	fb := retryBudgetFakeBus{}
	handlerCalled := false
	handler := func(ctx context.Context, m Message) error {
		handlerCalled = true
		return nil
	}

	msg := Message{
		ID: NewMessageID(),
		DeadLetter: &DeadLetter{
			RetryCount:         2,
			OriginalRoutingKey: "orders.created",
			FailureReason:      "handler_error",
		},
	}

	// Under a custom budget of 3, retry_count 2 is still eligible.
	if _, err := fb.deliver(context.Background(), msg, handler, WithMaxRetries(3)); err != nil {
		t.Fatalf("expected Ack (nil error) under budget, got %v", err)
	}
	if !handlerCalled {
		t.Fatalf("Handler should have been invoked: retry_count (2) < max_retries (3)")
	}

	// Under a custom budget of 2, retry_count 2 is at the ceiling.
	handlerCalled = false
	_, err := fb.deliver(context.Background(), msg, handler, WithMaxRetries(2))
	if handlerCalled {
		t.Fatalf("Handler MUST NOT be invoked once retry_count >= max_retries")
	}
	if reason, ok := IsReject(err); !ok || reason != "max_retries_exceeded" {
		t.Fatalf("expected terminal Reject(max_retries_exceeded), got %v", err)
	}
}
