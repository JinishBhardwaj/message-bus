package rabbitmq

import (
	"time"

	"github.com/JinishBhardwaj/message-bus-golang/bus"
)

// This file contains the pure routing-decision logic behind consumer.go's
// tiered-retry escalation and terminal-parking outcomes, deliberately
// factored out so it can be unit-tested without any AMQP dependency at all
// (no live broker, no fake channel needed) — see route_test.go. Mirrors the
// equivalent inline logic in the Python adapter's
// messagebus.rabbitmq.consumer (_escalate_to_next_stage,
// _terminal_reject_message).

// nextEscalationStage computes the 1-indexed tiered-retry stage a
// transiently-failed delivery should be escalated to next: retryCount + 1
// (retryCount is the x-death-derived DeadLetter.RetryCount already read for
// this delivery — 0 on a message's first-ever failure).
//
// Under correct operation (Consume's MaxRetries option == numStages,
// decidePreHandler having already confirmed retryCount < MaxRetries before
// the Handler ever ran), the returned stage is always a validly-declared
// one (<= numStages) and ok is true. ok is false — the defensive guard for
// a misconfigured caller whose MaxRetries exceeds numStages, or any other
// divergence — when the computed target stage would exceed the number of
// ACTUALLY declared stages; the caller MUST terminally park the message
// (failureReasonMaxRetriesExceeded) instead of publishing to an undeclared
// stage queue in that case.
func nextEscalationStage(retryCount, numStages int) (stage int, ok bool) {
	next := retryCount + 1
	if next < 1 || next > numStages {
		return 0, false
	}
	return next, true
}

// buildTerminalDeadLetter builds the *bus.DeadLetter to embed in a message
// this adapter is about to terminally park (via terminalRejectMessage in
// consumer.go), given whatever DeadLetter (if any) the incoming delivery
// already carried, the terminal reason, the number of configured retry
// stages, and the current time.
//
// If existing is nil (this is the message's first-ever dead-letter event —
// e.g. a pre-Handler poison condition detected on a message's very first
// delivery), RetryCount/OriginalRoutingKey/RetryStage default to
// 1/source/1 respectively, mirroring the Python adapter's
// _terminal_reject_message "first failure" branch exactly. Otherwise every
// field except FailureReason/DeathAt/MaxRetryStages is carried forward
// unchanged from existing.
//
// An empty reason is substituted with failureReasonPoisonMessage (the same
// fallback decide.go's decidePostHandler and deadletter.go's
// decodeDeadLetter already use), so the returned *bus.DeadLetter can never
// carry an empty FailureReason and therefore can never trip
// bus.EncodeMessage's dead_letter validation.
func buildTerminalDeadLetter(existing *bus.DeadLetter, source, reason string, numStages int, now time.Time) *bus.DeadLetter {
	var retryCount, retryStage int
	var originalRoutingKey string
	var history []bus.DeadLetterEvent

	if existing != nil {
		retryCount = existing.RetryCount
		originalRoutingKey = existing.OriginalRoutingKey
		history = existing.History
		retryStage = existing.RetryStage
	} else {
		retryCount = 1
		originalRoutingKey = source
		retryStage = 1
	}

	if reason == "" {
		reason = failureReasonPoisonMessage
	}

	return &bus.DeadLetter{
		RetryCount:         retryCount,
		OriginalRoutingKey: originalRoutingKey,
		FailureReason:      reason,
		DeathAt:            now,
		History:            history,
		RetryStage:         retryStage,
		MaxRetryStages:     numStages,
	}
}
