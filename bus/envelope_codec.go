package bus

import (
	"errors"
	"fmt"

	envelopev1 "github.com/JinishBhardwaj/message-bus-contracts/envelope/gen/go/messagebus/envelope/v1"
	"google.golang.org/protobuf/proto"
	anypb "google.golang.org/protobuf/types/known/anypb"
	timestamppb "google.golang.org/protobuf/types/known/timestamppb"
)

// schemaVersion is the only messagebus.envelope.v1.Envelope schema_version
// this codec knows how to produce and consume. Every Message this codec
// encodes sets schema_version to this value. On decode, a schema_version of
// 0 is accepted and treated identically to schemaVersion (per the envelope
// contract's versioning rule: 0 means "producer predates versioning", fall
// back to version-1 decoding rules); any other value is also decoded using
// these same version-1 rules, since this codec has no other rule set to
// fall back to yet — a future schema_version bump is the trigger for a new
// decode path in a later codec revision, not for rejecting the message
// here.
const schemaVersion = 1

// DecodeError represents a hard failure to decode a Message from wire
// bytes: malformed protobuf bytes, or a missing/invalid required field
// (bad/absent id, absent created_at, absent payload).
//
// A DecodeError always indicates a poison message per the contract
// documented in doc.go: a message that failed decode this way can never be
// successfully decoded by any amount of retrying, so a Consumer
// implementation MUST treat it as a Reject (failure_reason "decode_error"),
// not a Nack, and MUST NOT invoke a Handler with it.
//
// The one exception is a malformed dead_letter sub-message, which is a
// deliberately soft failure and does NOT produce a DecodeError — see
// Message.DeadLetterMalformed instead.
type DecodeError struct {
	// Field is the top-level envelope field that failed validation, or ""
	// if the failure was not attributable to a single field (e.g. the
	// input was not valid protobuf at all).
	Field string
	// Reason is a short, human-readable explanation.
	Reason string
	// Err is the underlying error, if any (e.g. a proto.Unmarshal error).
	// May be nil.
	Err error
}

func (e *DecodeError) Error() string {
	if e.Field != "" {
		return fmt.Sprintf("bus: decode envelope: field %q: %s", e.Field, e.Reason)
	}
	return fmt.Sprintf("bus: decode envelope: %s", e.Reason)
}

func (e *DecodeError) Unwrap() error { return e.Err }

// IsDecodeError reports whether err is (or wraps) a *DecodeError, i.e.
// whether err represents a poison message per the decode contract above.
func IsDecodeError(err error) bool {
	var de *DecodeError
	return errors.As(err, &de)
}

// EncodeMessage marshals m into wire bytes as a
// messagebus.envelope.v1.Envelope protobuf message. It fails fast (rather
// than emitting invalid bytes) if any required field is missing or
// malformed, so producer-side bugs are caught before anything reaches the
// wire. EncodeMessage is the sole (de)serialization entry point for
// producing wire bytes from a Message (SRP): everything else in this
// package works in terms of Message, never in terms of the wire bytes or
// the generated envelopev1.Envelope type directly.
func EncodeMessage(m Message) ([]byte, error) {
	env, err := newWireEnvelope(m)
	if err != nil {
		return nil, err
	}
	data, err := proto.Marshal(env)
	if err != nil {
		return nil, err
	}
	return data, nil
}

// DecodeMessage parses data (raw wire bytes) into a Message, enforcing
// every required-field rule documented on Message and DeadLetter above.
// Callers (typically provider adapters) SHOULD prefer DecodeMessage over
// calling proto.Unmarshal directly, because it guarantees that any non-nil
// error it returns is a *DecodeError (see IsDecodeError) — including for
// inputs that are not valid protobuf at all — which is what lets a Consumer
// implementation detect poison messages uniformly (see the poison-message
// contract in doc.go).
func DecodeMessage(data []byte) (Message, error) {
	var env envelopev1.Envelope
	if err := proto.Unmarshal(data, &env); err != nil {
		return Message{}, &DecodeError{Reason: "input is not valid envelope protobuf", Err: err}
	}
	return messageFromWireEnvelope(&env)
}

// newWireEnvelope builds and validates a *envelopev1.Envelope from m, ready
// to be marshaled. Validation happens here (not in Message) so that
// constructing a Message is never a failure point, only encoding it is —
// mirroring the cycle-1 JSON codec's NewEnvelope/MarshalJSON split.
func newWireEnvelope(m Message) (*envelopev1.Envelope, error) {
	if m.ID == "" {
		return nil, &DecodeError{Field: "id", Reason: "must not be empty"}
	}
	if !IsCanonicalUUID(m.ID) {
		return nil, &DecodeError{Field: "id", Reason: "must be a canonical lowercase UUID string"}
	}
	if m.CreatedAt.IsZero() {
		return nil, &DecodeError{Field: "created_at", Reason: "must not be the zero time"}
	}
	if m.Payload == nil {
		return nil, &DecodeError{Field: "payload", Reason: "must be present"}
	}

	env := &envelopev1.Envelope{
		SchemaVersion: schemaVersion,
		Id:            m.ID,
		Provider:      m.Provider,
		CreatedAt:     timestamppb.New(m.CreatedAt.UTC()),
		MessageType:   m.MessageType,
		Payload:       m.Payload,
		ReplyTo:       m.ReplyTo,
		CorrelationId: m.CorrelationID,
	}

	if len(m.Headers) > 0 {
		env.Headers = make(map[string]*anypb.Any, len(m.Headers))
		for k, v := range m.Headers {
			if v == nil {
				return nil, &DecodeError{Field: "headers", Reason: fmt.Sprintf("value for key %q must not be nil", k)}
			}
			env.Headers[k] = v
		}
	}

	if m.DeadLetter != nil {
		dl := m.DeadLetter
		if dl.RetryCount < 1 || dl.OriginalRoutingKey == "" || dl.FailureReason == "" || dl.DeathAt.IsZero() {
			return nil, &DecodeError{Field: "dead_letter", Reason: "retry_count (>=1), original_routing_key, failure_reason and death_at are all required"}
		}
		wdl := &envelopev1.DeadLetter{
			RetryCount:         uint32(dl.RetryCount),
			OriginalRoutingKey: dl.OriginalRoutingKey,
			FailureReason:      dl.FailureReason,
			DeathAt:            timestamppb.New(dl.DeathAt.UTC()),
			RetryStage:         uint32(dl.RetryStage),
			MaxRetryStages:     uint32(dl.MaxRetryStages),
		}
		if len(dl.History) > 0 {
			wdl.History = make([]*envelopev1.DeadLetterEvent, len(dl.History))
			for i, h := range dl.History {
				wdl.History[i] = &envelopev1.DeadLetterEvent{
					FailureReason: h.FailureReason,
					DeathAt:       timestamppb.New(h.DeathAt.UTC()),
				}
			}
		}
		env.DeadLetter = wdl
	}

	return env, nil
}

// messageFromWireEnvelope converts a decoded *envelopev1.Envelope into a
// Message, enforcing the same required-field rules as newWireEnvelope
// (mirrored, not shared, exactly like the cycle-1
// MarshalJSON/UnmarshalJSON split) plus the soft-fail dead_letter handling
// documented on Message.DeadLetterMalformed.
func messageFromWireEnvelope(env *envelopev1.Envelope) (Message, error) {
	if env.GetId() == "" {
		return Message{}, &DecodeError{Field: "id", Reason: "required field missing or empty"}
	}
	if !IsCanonicalUUID(env.GetId()) {
		return Message{}, &DecodeError{Field: "id", Reason: "must be a canonical lowercase UUID string"}
	}
	if env.GetCreatedAt() == nil {
		return Message{}, &DecodeError{Field: "created_at", Reason: "required field missing"}
	}
	createdAt := env.GetCreatedAt().AsTime()
	if createdAt.IsZero() {
		return Message{}, &DecodeError{Field: "created_at", Reason: "must not be the zero time"}
	}
	if env.GetPayload() == nil {
		return Message{}, &DecodeError{Field: "payload", Reason: "required field missing"}
	}

	m := Message{
		ID:            env.GetId(),
		Provider:      env.GetProvider(),
		CreatedAt:     createdAt.UTC(),
		MessageType:   env.GetMessageType(),
		Payload:       env.GetPayload(),
		ReplyTo:       env.GetReplyTo(),
		CorrelationID: env.GetCorrelationId(),
	}

	if len(env.GetHeaders()) > 0 {
		m.Headers = make(map[string]*anypb.Any, len(env.GetHeaders()))
		for k, v := range env.GetHeaders() {
			m.Headers[k] = v
		}
	}

	dl, malformed := decodeDeadLetter(env.GetDeadLetter())
	m.DeadLetter = dl
	m.DeadLetterMalformed = malformed

	return m, nil
}

// decodeDeadLetter implements the deliberate soft-fail behavior mirrored
// from the cycle-1 JSON codec: a malformed dead_letter sub-message never
// fails the overall Message decode. It returns (nil, "") when dead_letter
// is absent (the normal, non-dead-lettered case), a populated *DeadLetter
// on success, or (nil, reason) when present-but-malformed (missing a
// required sub-field).
func decodeDeadLetter(w *envelopev1.DeadLetter) (*DeadLetter, string) {
	if w == nil {
		return nil, ""
	}
	if w.GetRetryCount() == 0 {
		return nil, "dead_letter.retry_count is required (must be >= 1)"
	}
	if w.GetOriginalRoutingKey() == "" {
		return nil, "dead_letter.original_routing_key is required"
	}
	if w.GetFailureReason() == "" {
		return nil, "dead_letter.failure_reason is required"
	}
	if w.GetDeathAt() == nil {
		return nil, "dead_letter.death_at is required"
	}

	dl := &DeadLetter{
		RetryCount:         int(w.GetRetryCount()),
		OriginalRoutingKey: w.GetOriginalRoutingKey(),
		FailureReason:      w.GetFailureReason(),
		DeathAt:            w.GetDeathAt().AsTime().UTC(),
		RetryStage:         int(w.GetRetryStage()),
		MaxRetryStages:     int(w.GetMaxRetryStages()),
	}

	if len(w.GetHistory()) > 0 {
		history := make([]DeadLetterEvent, 0, len(w.GetHistory()))
		for i, h := range w.GetHistory() {
			if h.GetFailureReason() == "" || h.GetDeathAt() == nil {
				return nil, fmt.Sprintf("dead_letter.history[%d] is missing failure_reason or death_at", i)
			}
			history = append(history, DeadLetterEvent{
				FailureReason: h.GetFailureReason(),
				DeathAt:       h.GetDeathAt().AsTime().UTC(),
			})
		}
		dl.History = history
	}

	return dl, ""
}
