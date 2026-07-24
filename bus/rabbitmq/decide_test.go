package rabbitmq

import (
	"errors"
	"testing"

	"github.com/JinishBhardwaj/message-bus-golang/bus"
)

func TestDecidePreHandler(t *testing.T) {
	tests := []struct {
		name       string
		retryCount int
		maxRetries int
		want       outcome
	}{
		{"first delivery, zero retries", 0, bus.DefaultMaxRetries, outcome{kind: outcomeProceed}},
		{"under budget", 4, 5, outcome{kind: outcomeProceed}},
		{"exactly at ceiling", 5, 5, outcome{kind: outcomeReject, reason: failureReasonMaxRetriesExceeded}},
		{"over ceiling", 9, 5, outcome{kind: outcomeReject, reason: failureReasonMaxRetriesExceeded}},
		{"zero max retries, first attempt already over budget", 0, 0, outcome{kind: outcomeReject, reason: failureReasonMaxRetriesExceeded}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := decidePreHandler(tt.retryCount, tt.maxRetries)
			if got != tt.want {
				t.Fatalf("decidePreHandler(%d, %d) = %+v, want %+v", tt.retryCount, tt.maxRetries, got, tt.want)
			}
		})
	}
}

func TestDecidePostHandler(t *testing.T) {
	sentinel := errors.New("transient boom")

	tests := []struct {
		name string
		err  error
		want outcome
	}{
		{"nil error is Ack", nil, outcome{kind: outcomeAck}},
		{"plain error is Nack", sentinel, outcome{kind: outcomeNack}},
		{"Reject error is Reject with reason", bus.Reject("unsupported_content_type", sentinel), outcome{kind: outcomeReject, reason: "unsupported_content_type"}},
		{"Reject with nil wrapped error still Rejects", bus.Reject("invalid_payload", nil), outcome{kind: outcomeReject, reason: "invalid_payload"}},
		{"wrapped Reject is still detected", &wrappedErr{err: bus.Reject("poison", sentinel)}, outcome{kind: outcomeReject, reason: "poison"}},
		{"empty-reason Reject falls back to poison_message", bus.Reject("", sentinel), outcome{kind: outcomeReject, reason: failureReasonPoisonMessage}},
		{"whitespace-only reason Reject falls back to poison_message", bus.Reject("   ", sentinel), outcome{kind: outcomeReject, reason: failureReasonPoisonMessage}},
		{"empty-reason Reject with nil wrapped error still falls back to poison_message", bus.Reject("", nil), outcome{kind: outcomeReject, reason: failureReasonPoisonMessage}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := decidePostHandler(tt.err)
			if got != tt.want {
				t.Fatalf("decidePostHandler(%v) = %+v, want %+v", tt.err, got, tt.want)
			}
		})
	}
}

// wrappedErr is a minimal errors.Wrapper used to confirm decidePostHandler
// detects Reject through errors.As, not just a direct type assertion.
type wrappedErr struct{ err error }

func (w *wrappedErr) Error() string { return "wrapped: " + w.err.Error() }
func (w *wrappedErr) Unwrap() error { return w.err }

// TestFailureReasonConstants_AreStable is a tripwire against an accidental
// rename of any bus-assigned failure_reason string this adapter relies on
// (both here and cross-referenced by consumer.go, deadletter.go, route.go) —
// every one of these strings is part of the cross-language wire contract
// and must never change silently.
func TestFailureReasonConstants_AreStable(t *testing.T) {
	cases := []struct{ got, want string }{
		{failureReasonMaxRetriesExceeded, "max_retries_exceeded"},
		{failureReasonDecodeError, "decode_error"},
		{failureReasonUnregisteredMessageType, "unregistered_message_type"},
		{failureReasonPoisonMessage, "poison_message"},
	}
	for _, c := range cases {
		if c.got != c.want {
			t.Errorf("got %q, want %q", c.got, c.want)
		}
	}
}
