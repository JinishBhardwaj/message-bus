package rabbitmq

import (
	"strings"

	"github.com/JinishBhardwaj/message-bus-golang/bus"
)

// This file contains the pure decision logic behind the bus/doc.go
// ack/nack/reject/retry-budget contract, deliberately factored out of
// Consumer.Consume (consumer.go) so it can be unit-tested without any AMQP
// dependency at all (no live broker, no fake channel needed) — see
// decide_test.go.

// outcomeKind enumerates the three delivery outcomes from bus/doc.go
// section 1, plus a fourth internal-only value (outcomeProceed) used solely
// by decidePreHandler to mean "under budget, invoke the handler."
type outcomeKind int

const (
	outcomeProceed outcomeKind = iota
	outcomeAck
	outcomeNack
	outcomeReject
)

// outcome is the result of either decidePreHandler or decidePostHandler.
// reason is populated only when kind == outcomeReject.
type outcome struct {
	kind   outcomeKind
	reason string
}

// failureReasonMaxRetriesExceeded is the sole bus-assigned terminal
// failure_reason for an otherwise-ordinary (non-poison) message, per
// bus/doc.go section 2 rule 4.
const failureReasonMaxRetriesExceeded = "max_retries_exceeded"

// failureReasonDecodeError is the bus-assigned terminal poison
// failure_reason used when a delivery's body fails to decode as a valid
// envelope at all, per bus/doc.go section 2 rule 2.
const failureReasonDecodeError = "decode_error"

// failureReasonUnregisteredMessageType is the bus-assigned terminal poison
// failure_reason used when a delivery decodes fine but its MessageType has
// no Handler registered in the *bus.HandlerRegistry passed to Consume, per
// bus/doc.go section 2 rule 3. Mirrors the Python adapter's
// messagebus.rabbitmq.decide.FAILURE_REASON_UNREGISTERED_MESSAGE_TYPE
// exactly.
const failureReasonUnregisteredMessageType = "unregistered_message_type"

// failureReasonPoisonMessage is the stable placeholder failure_reason
// substituted by decidePostHandler whenever a Handler calls
// bus.Reject("", err) (or with a blank/whitespace-only reason) instead of
// supplying its own machine-readable reason. Without this substitution, an
// empty reason would flow unchanged into bus/envelope.go's strict
// non-empty-failure_reason validation: Envelope.MarshalJSON would then fail
// to encode the freshly-computed dead_letter update inside
// terminalRejectMessage, silently degrading that call to the
// terminalRejectRaw fallback (losing the dead_letter update) and, on the
// raw path, would have stamped an empty failure_reason onto the wire in
// violation of docs/envelope.md Section 7 ("failure_reason... required,
// non-empty").
//
// This is the exact string used by the Python implementation's decide.py
// (reason = exc.reason or "poison_message") so that this edge case's
// failure_reason is byte-for-byte identical across both language bindings.
const failureReasonPoisonMessage = "poison_message"

// decidePreHandler implements bus/doc.go section 2 rule 4: the retry-budget
// check every Consumer implementation MUST perform, using the
// provider-surfaced retryCount, before ever invoking the Handler. A nil
// DeadLetter on the incoming message must be translated to retryCount == 0
// by the caller before calling this function.
//
// Returns outcome{kind: outcomeProceed} if the handler should be invoked,
// or outcome{kind: outcomeReject, reason: "max_retries_exceeded"} if the
// budget is already exhausted and the handler must NOT be invoked at all.
func decidePreHandler(retryCount, maxRetries int) outcome {
	if retryCount >= maxRetries {
		return outcome{kind: outcomeReject, reason: failureReasonMaxRetriesExceeded}
	}
	return outcome{kind: outcomeProceed}
}

// decidePostHandler implements bus/doc.go section 1: the three outcomes a
// Handler's return value maps to, once it has actually returned (i.e. this
// is never called for an interrupted delivery — see consumer.go, which
// checks ctx before ever calling this).
//
//   - err == nil                  -> Ack
//   - err wraps a Reject(reason)  -> Reject(reason)
//   - any other non-nil err       -> Nack (transient; native DLX retry)
func decidePostHandler(err error) outcome {
	if err == nil {
		return outcome{kind: outcomeAck}
	}
	if reason, ok := bus.IsReject(err); ok {
		if strings.TrimSpace(reason) == "" {
			reason = failureReasonPoisonMessage
		}
		return outcome{kind: outcomeReject, reason: reason}
	}
	return outcome{kind: outcomeNack}
}
