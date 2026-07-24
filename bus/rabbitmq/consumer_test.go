package rabbitmq

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/JinishBhardwaj/message-bus-golang/bus"
)

// TestLogMalformedDeadLetter_LogsWarning is a regression test for the rule
// that a malformed dead_letter sub-message carried by an incoming wire
// envelope MUST be logged. The core (bus/envelope_codec.go) deliberately
// never logs itself — it only exposes Message.DeadLetterMalformed as a
// flag — so this adapter is the one place responsible for actually logging
// it.
func TestLogMalformedDeadLetter_LogsWarning(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	c := NewConsumer(nil, Config{URL: "amqp://unused", Logger: logger})

	msg := bus.Message{
		ID:                  "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
		DeadLetterMalformed: "dead_letter.death_at is required",
	}
	c.logMalformedDeadLetter(context.Background(), msg)

	out := buf.String()
	if !strings.Contains(out, "level=WARN") {
		t.Fatalf("log output = %q, want a WARN-level entry", out)
	}
	if !strings.Contains(out, msg.ID) {
		t.Fatalf("log output = %q, want it to include message_id %q", out, msg.ID)
	}
	if !strings.Contains(out, msg.DeadLetterMalformed) {
		t.Fatalf("log output = %q, want it to include the malformed-dead_letter detail %q", out, msg.DeadLetterMalformed)
	}
}

// TestLogMalformedDeadLetter_NoopWhenNotMalformed verifies the adapter
// stays silent for the overwhelmingly common case (no dead_letter, or a
// well-formed one) — logging must not fire spuriously.
func TestLogMalformedDeadLetter_NoopWhenNotMalformed(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	c := NewConsumer(nil, Config{URL: "amqp://unused", Logger: logger})

	msg := bus.Message{ID: "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21"}
	c.logMalformedDeadLetter(context.Background(), msg)

	if buf.Len() != 0 {
		t.Fatalf("log output = %q, want no output when DeadLetterMalformed is empty", buf.String())
	}
}

// TestLogMalformedDeadLetter_DefaultsToSlogDefault verifies Config's
// documented "nil Logger means slog.Default()" behavior actually takes
// effect via withDefaults (exercised by NewConsumer), so callers who never
// set Config.Logger still get this logging rather than a nil-pointer
// panic.
func TestLogMalformedDeadLetter_DefaultsToSlogDefault(t *testing.T) {
	c := NewConsumer(nil, Config{URL: "amqp://unused"})
	if c.cfg.Logger == nil {
		t.Fatalf("cfg.Logger = nil, want slog.Default() to have been substituted by withDefaults")
	}
}

// TestNewConsumer_AppliesConfigDefaults confirms NewConsumer applies
// withDefaults (RetryTTLs in particular — the tiered-retry stage count
// numStages downstream logic depends on) rather than storing cfg verbatim.
func TestNewConsumer_AppliesConfigDefaults(t *testing.T) {
	c := NewConsumer(nil, Config{URL: "amqp://unused"})
	if len(c.cfg.RetryTTLs) != len(DefaultRetryStageTTLs) {
		t.Fatalf("len(cfg.RetryTTLs) = %d, want %d (DefaultRetryStageTTLs)", len(c.cfg.RetryTTLs), len(DefaultRetryStageTTLs))
	}
}
