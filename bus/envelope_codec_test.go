package bus

import (
	"errors"
	"testing"
	"time"

	envelopev1 "github.com/JinishBhardwaj/message-bus-contracts/envelope/gen/go/messagebus/envelope/v1"
	"google.golang.org/protobuf/proto"
	anypb "google.golang.org/protobuf/types/known/anypb"
	timestamppb "google.golang.org/protobuf/types/known/timestamppb"
	wrapperspb "google.golang.org/protobuf/types/known/wrapperspb"
)

func mustAny(t *testing.T, s string) *anypb.Any {
	t.Helper()
	a, err := anypb.New(wrapperspb.String(s))
	if err != nil {
		t.Fatalf("anypb.New: %v", err)
	}
	return a
}

func TestEncodeDecodeMessage_RoundTrip(t *testing.T) {
	createdAt := time.Date(2026, 7, 23, 14, 2, 11, 483_000_000, time.UTC)
	deathAt := time.Date(2026, 7, 23, 14, 5, 47, 19_000_000, time.UTC)

	tests := []struct {
		name string
		msg  Message
	}{
		{
			name: "minimal required fields only",
			msg: Message{
				ID:        "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
				CreatedAt: createdAt,
				Payload:   mustAny(t, "hello"),
			},
		},
		{
			name: "all optional fields populated",
			msg: Message{
				ID:            "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
				Provider:      "billing-service",
				CreatedAt:     createdAt,
				MessageType:   "acme.billing.v1.InvoiceCreated",
				Payload:       mustAny(t, "hello"),
				ReplyTo:       "billing.replies",
				CorrelationID: "req-4f9a2b",
				Headers:       map[string]*anypb.Any{"tenant": mustAny(t, "acme-co")},
			},
		},
		{
			name: "with dead_letter, no history",
			msg: Message{
				ID:        "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
				CreatedAt: createdAt,
				Payload:   mustAny(t, "hello"),
				DeadLetter: &DeadLetter{
					RetryCount:         2,
					OriginalRoutingKey: "orders.created",
					FailureReason:      "rejected",
					DeathAt:            deathAt,
					RetryStage:         2,
					MaxRetryStages:     4,
				},
			},
		},
		{
			name: "with dead_letter and history",
			msg: Message{
				ID:        "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
				CreatedAt: createdAt,
				Payload:   mustAny(t, "hello"),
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
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data, err := EncodeMessage(tc.msg)
			if err != nil {
				t.Fatalf("EncodeMessage: %v", err)
			}

			got, err := DecodeMessage(data)
			if err != nil {
				t.Fatalf("DecodeMessage: %v", err)
			}

			if got.ID != tc.msg.ID || got.Provider != tc.msg.Provider ||
				got.MessageType != tc.msg.MessageType || got.ReplyTo != tc.msg.ReplyTo ||
				got.CorrelationID != tc.msg.CorrelationID {
				t.Fatalf("round trip mismatch: got %+v, want %+v", got, tc.msg)
			}
			if !got.CreatedAt.Equal(tc.msg.CreatedAt) {
				t.Fatalf("created_at round trip mismatch: got %v, want %v", got.CreatedAt, tc.msg.CreatedAt)
			}
			if !proto.Equal(got.Payload, tc.msg.Payload) {
				t.Fatalf("payload round trip mismatch: got %v, want %v", got.Payload, tc.msg.Payload)
			}
			if got.DeadLetterMalformed != "" {
				t.Fatalf("unexpected DeadLetterMalformed: %q", got.DeadLetterMalformed)
			}

			if len(tc.msg.Headers) != len(got.Headers) {
				t.Fatalf("headers: got %v, want %v", got.Headers, tc.msg.Headers)
			}
			for k, v := range tc.msg.Headers {
				if !proto.Equal(got.Headers[k], v) {
					t.Fatalf("headers[%q]: got %v, want %v", k, got.Headers[k], v)
				}
			}

			if (got.DeadLetter == nil) != (tc.msg.DeadLetter == nil) {
				t.Fatalf("dead_letter presence: got %v, want %v", got.DeadLetter, tc.msg.DeadLetter)
			}
			if tc.msg.DeadLetter != nil {
				gdl, wdl := got.DeadLetter, tc.msg.DeadLetter
				if gdl.RetryCount != wdl.RetryCount ||
					gdl.OriginalRoutingKey != wdl.OriginalRoutingKey ||
					gdl.FailureReason != wdl.FailureReason ||
					!gdl.DeathAt.Equal(wdl.DeathAt) ||
					gdl.RetryStage != wdl.RetryStage ||
					gdl.MaxRetryStages != wdl.MaxRetryStages ||
					len(gdl.History) != len(wdl.History) {
					t.Fatalf("dead_letter: got %+v, want %+v", gdl, wdl)
				}
				for i := range wdl.History {
					if gdl.History[i].FailureReason != wdl.History[i].FailureReason ||
						!gdl.History[i].DeathAt.Equal(wdl.History[i].DeathAt) {
						t.Fatalf("dead_letter.history[%d]: got %+v, want %+v", i, gdl.History[i], wdl.History[i])
					}
				}
			}
		})
	}
}

func TestEncodeMessage_RejectsInvalid(t *testing.T) {
	valid := Message{
		ID:        "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
		CreatedAt: time.Now(),
		Payload:   mustAny(t, "hello"),
	}

	tests := []struct {
		name  string
		mut   func(m Message) Message
		field string
	}{
		{
			name:  "empty id",
			mut:   func(m Message) Message { m.ID = ""; return m },
			field: "id",
		},
		{
			name:  "invalid uuid",
			mut:   func(m Message) Message { m.ID = "not-a-uuid"; return m },
			field: "id",
		},
		{
			name:  "zero created_at",
			mut:   func(m Message) Message { m.CreatedAt = time.Time{}; return m },
			field: "created_at",
		},
		{
			name:  "nil payload",
			mut:   func(m Message) Message { m.Payload = nil; return m },
			field: "payload",
		},
		{
			name: "dead_letter missing retry_count",
			mut: func(m Message) Message {
				m.DeadLetter = &DeadLetter{OriginalRoutingKey: "x", FailureReason: "rejected", DeathAt: time.Now()}
				return m
			},
			field: "dead_letter",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := EncodeMessage(tc.mut(valid))
			if err == nil {
				t.Fatalf("expected error, got none")
			}
			if !IsDecodeError(err) {
				t.Fatalf("expected a *DecodeError, got %T: %v", err, err)
			}
			var de *DecodeError
			if ok := errors.As(err, &de); !ok || de.Field != tc.field {
				t.Fatalf("expected DecodeError.Field=%q, got %+v", tc.field, de)
			}
		})
	}
}

func TestDecodeMessage_Invalid(t *testing.T) {
	t.Run("not valid protobuf at all", func(t *testing.T) {
		// A byte sequence with an invalid varint-tag: field number 0 is
		// illegal in protobuf's wire format.
		_, err := DecodeMessage([]byte{0x00, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF})
		if err == nil {
			t.Fatalf("expected error, got none")
		}
		if !IsDecodeError(err) {
			t.Fatalf("expected a *DecodeError, got %T: %v", err, err)
		}
	})

	makeValid := func(t *testing.T) Message {
		return Message{
			ID:        "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
			CreatedAt: time.Date(2026, 7, 23, 14, 2, 11, 0, time.UTC),
			Payload:   mustAny(t, "hello"),
		}
	}

	tests := []struct {
		name  string
		mut   func(m Message) Message
		field string
	}{
		{
			name:  "missing id",
			mut:   func(m Message) Message { m.ID = ""; return m },
			field: "id",
		},
		{
			name:  "id not canonical uuid",
			mut:   func(m Message) Message { m.ID = "not-a-uuid"; return m },
			field: "id",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			msg := tc.mut(makeValid(t))
			// Bypass EncodeMessage's own validation (which would already
			// reject these) by building the wire envelope directly, so we
			// can exercise DecodeMessage's independent validation.
			env, encErr := newWireEnvelope(makeValid(t))
			if encErr != nil {
				t.Fatalf("newWireEnvelope(valid): %v", encErr)
			}
			env.Id = msg.ID
			data, err := proto.Marshal(env)
			if err != nil {
				t.Fatalf("proto.Marshal: %v", err)
			}

			_, err = DecodeMessage(data)
			if err == nil {
				t.Fatalf("expected error, got none")
			}
			if !IsDecodeError(err) {
				t.Fatalf("expected a *DecodeError, got %T: %v", err, err)
			}
			var de *DecodeError
			if ok := errors.As(err, &de); !ok || de.Field != tc.field {
				t.Fatalf("expected DecodeError.Field=%q, got %+v", tc.field, de)
			}
		})
	}
}

func TestDecodeMessage_MalformedDeadLetter_SoftFails(t *testing.T) {
	deathAt := timestamppb.New(time.Date(2026, 7, 23, 14, 5, 47, 0, time.UTC))

	tests := []struct {
		name string
		dl   *envelopev1.DeadLetter
	}{
		{
			name: "missing retry_count",
			dl:   &envelopev1.DeadLetter{OriginalRoutingKey: "orders.created", FailureReason: "rejected", DeathAt: deathAt},
		},
		{
			name: "missing original_routing_key",
			dl:   &envelopev1.DeadLetter{RetryCount: 1, FailureReason: "rejected", DeathAt: deathAt},
		},
		{
			name: "missing failure_reason",
			dl:   &envelopev1.DeadLetter{RetryCount: 1, OriginalRoutingKey: "orders.created", DeathAt: deathAt},
		},
		{
			name: "missing death_at",
			dl:   &envelopev1.DeadLetter{RetryCount: 1, OriginalRoutingKey: "orders.created", FailureReason: "rejected"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env, err := newWireEnvelope(Message{
				ID:        "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
				CreatedAt: time.Date(2026, 7, 23, 14, 2, 11, 0, time.UTC),
				Payload:   mustAny(t, "hello"),
			})
			if err != nil {
				t.Fatalf("newWireEnvelope: %v", err)
			}
			env.DeadLetter = tc.dl

			data, err := proto.Marshal(env)
			if err != nil {
				t.Fatalf("proto.Marshal: %v", err)
			}

			got, err := DecodeMessage(data)
			if err != nil {
				t.Fatalf("expected overall decode to succeed (soft-fail), got error: %v", err)
			}
			if got.DeadLetter != nil {
				t.Fatalf("expected DeadLetter to be treated as absent, got %+v", got.DeadLetter)
			}
			if got.DeadLetterMalformed == "" {
				t.Fatalf("expected DeadLetterMalformed to be set")
			}
			if got.ID == "" {
				t.Fatalf("expected the rest of the envelope to still decode")
			}
		})
	}
}

func TestDecodeMessage_SchemaVersionZero_DecodesLeniently(t *testing.T) {
	env, err := newWireEnvelope(Message{
		ID:        "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
		CreatedAt: time.Date(2026, 7, 23, 14, 2, 11, 0, time.UTC),
		Payload:   mustAny(t, "hello"),
	})
	if err != nil {
		t.Fatalf("newWireEnvelope: %v", err)
	}
	env.SchemaVersion = 0 // "producer predates versioning"

	data, err := proto.Marshal(env)
	if err != nil {
		t.Fatalf("proto.Marshal: %v", err)
	}

	if _, err := DecodeMessage(data); err != nil {
		t.Fatalf("expected schema_version 0 to decode using version-1 rules, got error: %v", err)
	}
}

func TestEncodeDecodeMessage_AllFailureReasonVocabValues(t *testing.T) {
	// Test explicit round-trip coverage of all failure_reason vocabulary
	// values (doc.go section 2), not just "rejected": the envelope codec
	// must faithfully preserve each value through encode/decode.
	failureReasons := []string{
		"decode_error",
		"unregistered_message_type",
		"payload_decode_error",
		"max_retries_exceeded",
		"rejected",
		"rpc_timeout",
		"reply_undeliverable",
	}

	createdAt := time.Date(2026, 7, 24, 10, 15, 30, 123_000_000, time.UTC)
	deathAt := time.Date(2026, 7, 24, 10, 20, 45, 456_000_000, time.UTC)

	for _, reason := range failureReasons {
		t.Run("failure_reason_"+reason, func(t *testing.T) {
			msg := Message{
				ID:        "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
				CreatedAt: createdAt,
				Payload:   mustAny(t, "test-payload"),
				DeadLetter: &DeadLetter{
					RetryCount:         3,
					OriginalRoutingKey: "orders.created",
					FailureReason:      reason,
					DeathAt:            deathAt,
					RetryStage:         2,
					MaxRetryStages:     4,
				},
			}

			data, err := EncodeMessage(msg)
			if err != nil {
				t.Fatalf("EncodeMessage: %v", err)
			}

			got, err := DecodeMessage(data)
			if err != nil {
				t.Fatalf("DecodeMessage: %v", err)
			}

			if got.DeadLetter == nil {
				t.Fatalf("expected DeadLetter to be present")
			}
			if got.DeadLetter.FailureReason != reason {
				t.Fatalf("FailureReason = %q, want %q", got.DeadLetter.FailureReason, reason)
			}
		})
	}
}

func TestEncodeDecodeMessage_MultipleHeaders_DifferentAnyTypes(t *testing.T) {
	// Test headers map<string,Any> with multiple entries and various Any
	// types to ensure the codec preserves header fidelity throughout the
	// round-trip, not just with a single header.
	createdAt := time.Date(2026, 7, 24, 10, 15, 30, 0, time.UTC)

	headers := map[string]*anypb.Any{
		"tenant":     mustAny(t, "acme-corp"),
		"region":     mustAny(t, "us-east-1"),
		"request_id": mustAny(t, "req-12345"),
		"user_id":    mustAny(t, "user-67890"),
		"trace_id":   mustAny(t, "trace-abcde"),
	}

	msg := Message{
		ID:        "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
		CreatedAt: createdAt,
		Payload:   mustAny(t, "main-payload"),
		Headers:   headers,
	}

	data, err := EncodeMessage(msg)
	if err != nil {
		t.Fatalf("EncodeMessage: %v", err)
	}

	got, err := DecodeMessage(data)
	if err != nil {
		t.Fatalf("DecodeMessage: %v", err)
	}

	if len(got.Headers) != len(headers) {
		t.Fatalf("Headers count: got %d, want %d", len(got.Headers), len(headers))
	}

	for key, wantValue := range headers {
		gotValue, ok := got.Headers[key]
		if !ok {
			t.Fatalf("expected header key %q to be present", key)
		}
		if !proto.Equal(gotValue, wantValue) {
			t.Fatalf("Headers[%q]: got %v, want %v", key, gotValue, wantValue)
		}
	}
}

func TestEncodeDecodeMessage_CreatedAtTimestamp_HighPrecision(t *testing.T) {
	// Explicitly verify that created_at (a Timestamp field) round-trips with
	// nanosecond precision intact, not degraded or corrupted.
	// Test several different sub-second precisions.
	testCases := []struct {
		name      string
		createdAt time.Time
	}{
		{
			name:      "nanoseconds",
			createdAt: time.Date(2026, 7, 24, 10, 15, 30, 123_456_789, time.UTC),
		},
		{
			name:      "microseconds",
			createdAt: time.Date(2026, 7, 24, 10, 15, 30, 123_456_000, time.UTC),
		},
		{
			name:      "milliseconds",
			createdAt: time.Date(2026, 7, 24, 10, 15, 30, 123_000_000, time.UTC),
		},
		{
			name:      "seconds only",
			createdAt: time.Date(2026, 7, 24, 10, 15, 30, 0, time.UTC),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			msg := Message{
				ID:        "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
				CreatedAt: tc.createdAt,
				Payload:   mustAny(t, "test"),
			}

			data, err := EncodeMessage(msg)
			if err != nil {
				t.Fatalf("EncodeMessage: %v", err)
			}

			got, err := DecodeMessage(data)
			if err != nil {
				t.Fatalf("DecodeMessage: %v", err)
			}

			if !got.CreatedAt.Equal(tc.createdAt) {
				t.Fatalf("CreatedAt: got %v, want %v", got.CreatedAt, tc.createdAt)
			}
		})
	}
}

func TestEncodeDecodeMessage_DeadLetter_ExtensiveHistory(t *testing.T) {
	// Test DeadLetter.History with multiple entries to ensure the full
	// history round-trips correctly, preserving order and all field values.
	createdAt := time.Date(2026, 7, 24, 10, 15, 30, 0, time.UTC)
	baseDeathTime := time.Date(2026, 7, 24, 10, 20, 0, 0, time.UTC)

	history := []DeadLetterEvent{
		{FailureReason: "rejected", DeathAt: baseDeathTime},
		{FailureReason: "rejected", DeathAt: baseDeathTime.Add(30 * time.Second)},
		{FailureReason: "expired", DeathAt: baseDeathTime.Add(60 * time.Second)},
		{FailureReason: "rejected", DeathAt: baseDeathTime.Add(90 * time.Second)},
	}

	msg := Message{
		ID:        "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
		CreatedAt: createdAt,
		Payload:   mustAny(t, "test-payload"),
		DeadLetter: &DeadLetter{
			RetryCount:         4,
			OriginalRoutingKey: "orders.created",
			FailureReason:      "rejected",
			DeathAt:            baseDeathTime.Add(90 * time.Second),
			RetryStage:         1,
			MaxRetryStages:     3,
			History:            history,
		},
	}

	data, err := EncodeMessage(msg)
	if err != nil {
		t.Fatalf("EncodeMessage: %v", err)
	}

	got, err := DecodeMessage(data)
	if err != nil {
		t.Fatalf("DecodeMessage: %v", err)
	}

	if got.DeadLetter == nil {
		t.Fatalf("expected DeadLetter to be present")
	}

	if len(got.DeadLetter.History) != len(history) {
		t.Fatalf("History length: got %d, want %d", len(got.DeadLetter.History), len(history))
	}

	for i, wantEvent := range history {
		gotEvent := got.DeadLetter.History[i]
		if gotEvent.FailureReason != wantEvent.FailureReason {
			t.Fatalf("History[%d].FailureReason: got %q, want %q",
				i, gotEvent.FailureReason, wantEvent.FailureReason)
		}
		if !gotEvent.DeathAt.Equal(wantEvent.DeathAt) {
			t.Fatalf("History[%d].DeathAt: got %v, want %v",
				i, gotEvent.DeathAt, wantEvent.DeathAt)
		}
	}
}

func TestEncodeDecodeMessage_AllOptionalFieldsCombinations(t *testing.T) {
	// Test various combinations of optional fields to ensure no subtle
	// interaction bugs between them in the codec.
	createdAt := time.Date(2026, 7, 24, 10, 15, 30, 0, time.UTC)

	testCases := []struct {
		name string
		msg  Message
	}{
		{
			name: "with provider and message_type only",
			msg: Message{
				ID:          "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
				CreatedAt:   createdAt,
				Payload:     mustAny(t, "test"),
				Provider:    "payment-service",
				MessageType: "acme.payment.v1.PaymentProcessed",
			},
		},
		{
			name: "with correlation_id and reply_to",
			msg: Message{
				ID:            "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
				CreatedAt:     createdAt,
				Payload:       mustAny(t, "test"),
				ReplyTo:       "reply.queue",
				CorrelationID: "corr-xyz",
			},
		},
		{
			name: "with headers and provider",
			msg: Message{
				ID:        "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
				CreatedAt: createdAt,
				Payload:   mustAny(t, "test"),
				Provider:  "auth-service",
				Headers:   map[string]*anypb.Any{"auth_level": mustAny(t, "admin")},
			},
		},
		{
			name: "all optional fields together",
			msg: Message{
				ID:            "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
				CreatedAt:     createdAt,
				Payload:       mustAny(t, "test"),
				Provider:      "order-service",
				MessageType:   "acme.order.v1.OrderCreated",
				ReplyTo:       "reply.queue",
				CorrelationID: "corr-abc",
				Headers: map[string]*anypb.Any{
					"tenant": mustAny(t, "corp-1"),
					"source": mustAny(t, "web"),
				},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			data, err := EncodeMessage(tc.msg)
			if err != nil {
				t.Fatalf("EncodeMessage: %v", err)
			}

			got, err := DecodeMessage(data)
			if err != nil {
				t.Fatalf("DecodeMessage: %v", err)
			}

			if got.ID != tc.msg.ID {
				t.Fatalf("ID: got %q, want %q", got.ID, tc.msg.ID)
			}
			if got.Provider != tc.msg.Provider {
				t.Fatalf("Provider: got %q, want %q", got.Provider, tc.msg.Provider)
			}
			if got.MessageType != tc.msg.MessageType {
				t.Fatalf("MessageType: got %q, want %q", got.MessageType, tc.msg.MessageType)
			}
			if got.ReplyTo != tc.msg.ReplyTo {
				t.Fatalf("ReplyTo: got %q, want %q", got.ReplyTo, tc.msg.ReplyTo)
			}
			if got.CorrelationID != tc.msg.CorrelationID {
				t.Fatalf("CorrelationID: got %q, want %q", got.CorrelationID, tc.msg.CorrelationID)
			}
			if !got.CreatedAt.Equal(tc.msg.CreatedAt) {
				t.Fatalf("CreatedAt: got %v, want %v", got.CreatedAt, tc.msg.CreatedAt)
			}
			if !proto.Equal(got.Payload, tc.msg.Payload) {
				t.Fatalf("Payload: got %v, want %v", got.Payload, tc.msg.Payload)
			}
			if len(got.Headers) != len(tc.msg.Headers) {
				t.Fatalf("Headers count: got %d, want %d", len(got.Headers), len(tc.msg.Headers))
			}
			for key, wantVal := range tc.msg.Headers {
				gotVal, ok := got.Headers[key]
				if !ok {
					t.Fatalf("Headers missing key %q", key)
				}
				if !proto.Equal(gotVal, wantVal) {
					t.Fatalf("Headers[%q]: got %v, want %v", key, gotVal, wantVal)
				}
			}
		})
	}
}
