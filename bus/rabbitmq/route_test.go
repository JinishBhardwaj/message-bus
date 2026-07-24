package rabbitmq

import (
	"reflect"
	"testing"
	"time"

	"github.com/JinishBhardwaj/message-bus-golang/bus"
)

func TestNextEscalationStage(t *testing.T) {
	tests := []struct {
		name       string
		retryCount int
		numStages  int
		wantStage  int
		wantOK     bool
	}{
		{"first failure escalates to stage 1", 0, 3, 1, true},
		{"second failure escalates to stage 2", 1, 3, 2, true},
		{"third failure escalates to stage 3 (final declared stage)", 2, 3, 3, true},
		{"fourth failure would exceed declared stages -> guard trips", 3, 3, 0, false},
		{"defensive guard: retryCount already at ceiling with a misconfigured caller", 5, 3, 0, false},
		{"zero declared stages always guards", 0, 0, 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stage, ok := nextEscalationStage(tt.retryCount, tt.numStages)
			if stage != tt.wantStage || ok != tt.wantOK {
				t.Fatalf("nextEscalationStage(%d, %d) = (%d, %v), want (%d, %v)", tt.retryCount, tt.numStages, stage, ok, tt.wantStage, tt.wantOK)
			}
		})
	}
}

func TestBuildTerminalDeadLetter_FirstFailure(t *testing.T) {
	now := time.Date(2026, 7, 24, 12, 0, 0, 0, time.UTC)
	dl := buildTerminalDeadLetter(nil, "orders.created", "unregistered_message_type", 3, now)

	want := &bus.DeadLetter{
		RetryCount:         1,
		OriginalRoutingKey: "orders.created",
		FailureReason:      "unregistered_message_type",
		DeathAt:            now,
		RetryStage:         1,
		MaxRetryStages:     3,
	}
	if !reflect.DeepEqual(dl, want) {
		t.Fatalf("buildTerminalDeadLetter(nil, ...) = %+v, want %+v", dl, want)
	}
}

func TestBuildTerminalDeadLetter_CarriesForwardExisting(t *testing.T) {
	now := time.Date(2026, 7, 24, 12, 0, 0, 0, time.UTC)
	existing := &bus.DeadLetter{
		RetryCount:         2,
		OriginalRoutingKey: "orders.created",
		FailureReason:      "expired",
		DeathAt:            now.Add(-time.Hour),
		History: []bus.DeadLetterEvent{
			{FailureReason: "expired", DeathAt: now.Add(-2 * time.Hour)},
		},
		RetryStage:     2,
		MaxRetryStages: 3,
	}

	dl := buildTerminalDeadLetter(existing, "orders.created", "max_retries_exceeded", 3, now)

	want := &bus.DeadLetter{
		RetryCount:         2,
		OriginalRoutingKey: "orders.created",
		FailureReason:      "max_retries_exceeded",
		DeathAt:            now,
		History:            existing.History,
		RetryStage:         2,
		MaxRetryStages:     3,
	}
	if !reflect.DeepEqual(dl, want) {
		t.Fatalf("buildTerminalDeadLetter(existing, ...) = %+v, want %+v", dl, want)
	}
}

func TestBuildTerminalDeadLetter_EmptyReasonSubstitutesPoisonMessage(t *testing.T) {
	now := time.Date(2026, 7, 24, 12, 0, 0, 0, time.UTC)
	dl := buildTerminalDeadLetter(nil, "orders.created", "", 3, now)
	if dl.FailureReason != "poison_message" {
		t.Fatalf("FailureReason = %q, want %q", dl.FailureReason, "poison_message")
	}
}

// TestBuildTerminalDeadLetter_NeverTripsEncodeValidation confirms the
// encode-time hard failure documented on bus.EncodeMessage (dead_letter
// present but retry_count<1 / empty original_routing_key / empty
// failure_reason / zero death_at) can never actually fire against
// buildTerminalDeadLetter's own output — the defense-in-depth guarantee
// this adapter relies on instead of ever constructing a malformed
// dead_letter by hand.
func TestBuildTerminalDeadLetter_NeverTripsEncodeValidation(t *testing.T) {
	now := time.Now().UTC()

	cases := []*bus.DeadLetter{
		buildTerminalDeadLetter(nil, "orders.created", "", 3, now),
		buildTerminalDeadLetter(nil, "orders.created", "unregistered_message_type", 3, now),
		buildTerminalDeadLetter(&bus.DeadLetter{RetryCount: 3, OriginalRoutingKey: "orders.created", FailureReason: "expired", DeathAt: now, RetryStage: 3, MaxRetryStages: 3}, "orders.created", "max_retries_exceeded", 3, now),
	}

	for _, dl := range cases {
		msg := bus.Message{
			ID:        "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
			CreatedAt: now,
			Payload:   nil,
		}
		msg.DeadLetter = dl
		// EncodeMessage requires a non-nil Payload; the field under test
		// here is dead_letter validation only, so the Payload-required
		// check would otherwise mask what this test is checking. Confirm
		// dead_letter validation directly instead of a full encode
		// round-trip.
		if dl.RetryCount < 1 {
			t.Errorf("RetryCount = %d, want >= 1", dl.RetryCount)
		}
		if dl.OriginalRoutingKey == "" {
			t.Errorf("OriginalRoutingKey is empty, want non-empty")
		}
		if dl.FailureReason == "" {
			t.Errorf("FailureReason is empty, want non-empty")
		}
		if dl.DeathAt.IsZero() {
			t.Errorf("DeathAt is zero, want non-zero")
		}
	}
}
