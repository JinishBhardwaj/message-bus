package bus

import (
	"testing"
	"time"

	anypb "google.golang.org/protobuf/types/known/anypb"
	wrapperspb "google.golang.org/protobuf/types/known/wrapperspb"
)

func TestMessage_ZeroValue(t *testing.T) {
	var m Message
	if m.DeadLetter != nil {
		t.Fatalf("zero-value Message.DeadLetter should be nil (first delivery attempt), got %+v", m.DeadLetter)
	}
	if len(m.Headers) != 0 {
		t.Fatalf("zero-value Message.Headers should be empty, got %+v", m.Headers)
	}
	if m.Payload != nil {
		t.Fatalf("zero-value Message.Payload should be nil, got %+v", m.Payload)
	}
}

func TestMessage_HeadersNilAndEmptyAreEquivalent(t *testing.T) {
	// An absent/empty headers map MUST be treated identically. At the
	// Message level that means callers should be able to range over a nil
	// map exactly like an empty one, with no special casing required.
	tests := []map[string]*anypb.Any{nil, {}}
	for _, h := range tests {
		m := Message{Headers: h}
		count := 0
		for range m.Headers {
			count++
		}
		if count != 0 {
			t.Fatalf("expected no headers, got %d", count)
		}
	}
}

func TestMessage_Construction_AllFieldsAccessible(t *testing.T) {
	payload, err := anypb.New(wrapperspb.String("hello"))
	if err != nil {
		t.Fatalf("anypb.New: %v", err)
	}
	header, err := anypb.New(wrapperspb.String("acme-co"))
	if err != nil {
		t.Fatalf("anypb.New: %v", err)
	}
	createdAt := time.Date(2026, 7, 23, 14, 2, 11, 0, time.UTC)
	deathAt := time.Date(2026, 7, 23, 14, 5, 47, 0, time.UTC)

	m := Message{
		ID:            "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
		Provider:      "billing-service",
		CreatedAt:     createdAt,
		MessageType:   "acme.billing.v1.InvoiceCreated",
		Payload:       payload,
		ReplyTo:       "billing.replies",
		CorrelationID: "req-4f9a2b",
		Headers:       map[string]*anypb.Any{"tenant": header},
		DeadLetter: &DeadLetter{
			RetryCount:         2,
			OriginalRoutingKey: "orders.created",
			FailureReason:      "rejected",
			DeathAt:            deathAt,
			RetryStage:         2,
			MaxRetryStages:     4,
			History: []DeadLetterEvent{
				{FailureReason: "expired", DeathAt: deathAt.Add(-time.Minute)},
				{FailureReason: "rejected", DeathAt: deathAt},
			},
		},
	}

	if m.ID == "" || m.Provider == "" || m.MessageType == "" || m.Payload == nil {
		t.Fatalf("expected all core fields to be set, got %+v", m)
	}
	if !m.CreatedAt.Equal(createdAt) {
		t.Fatalf("CreatedAt = %v, want %v", m.CreatedAt, createdAt)
	}
	if m.Headers["tenant"] == nil {
		t.Fatalf("expected header %q to be accessible", "tenant")
	}
	var unpacked wrapperspb.StringValue
	if err := m.Payload.UnmarshalTo(&unpacked); err != nil {
		t.Fatalf("UnmarshalTo: %v", err)
	}
	if unpacked.GetValue() != "hello" {
		t.Fatalf("payload round trip: got %q, want %q", unpacked.GetValue(), "hello")
	}
	if m.DeadLetter == nil || m.DeadLetter.RetryStage != 2 || m.DeadLetter.MaxRetryStages != 4 {
		t.Fatalf("expected tiered-retry-stage fields to be accessible, got %+v", m.DeadLetter)
	}
	if len(m.DeadLetter.History) != 2 {
		t.Fatalf("expected 2 history entries, got %d", len(m.DeadLetter.History))
	}
}

func TestDeadLetterEvent_FieldsIndependentOfDeadLetter(t *testing.T) {
	// History entries carry only failure_reason/death_at, never
	// retry_count/original_routing_key/retry_stage/max_retry_stages -
	// enforced structurally by DeadLetterEvent having no such fields.
	var _ = DeadLetterEvent{FailureReason: "expired"}
}
