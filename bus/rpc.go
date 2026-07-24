package bus

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	envelopev1 "github.com/JinishBhardwaj/message-bus-contracts/envelope/gen/go/messagebus/envelope/v1"
	"google.golang.org/protobuf/proto"
	anypb "google.golang.org/protobuf/types/known/anypb"
)

// This file is the generic (provider-agnostic, ZERO amqp091) request/reply
// RPC layer built on top of Publisher/Consumer/HandlerRegistry/typed.go
// (Decision E, mirroring the Python messagebus.rpc module byte-for-behavior
// — see that module's docstring for the full rationale this file follows).
// It knows nothing about exclusive queues, exchanges, or any other
// broker-specific reply-queue mechanics: that plumbing is entirely an
// ADAPTER concern (see bus/rabbitmq/reply.go), reduced here to exactly two
// small structural seams a Publisher must additionally satisfy:
//
//   - ReplyTransport — the CALLER side: ReplyDestination (where to tell the
//     responder to send its reply), RegisterReply/ReleaseReply (reserve/
//     release a reply slot for one correlation_id). Call is written
//     entirely against this seam.
//   - ReplyPublisher — the RESPONDER side: PublishReply, a publish
//     operation that MUST NOT perform any per-destination topology
//     auto-declare (the destination is always an already-existing,
//     caller-owned reply queue the responder does not own and must never
//     attempt to redeclare). RegisterRPCHandler's generated adapter is
//     written entirely against this seam.
//
// See bus/rabbitmq/reply.go (ReplyTransport) and
// bus/rabbitmq/publisher.go's PublishReply method for this codebase's one
// concrete implementation of each.
//
// --------------------------------------------------------------------------
// Timeout (Decision E: purely caller-driven, no library default)
// --------------------------------------------------------------------------
//
// Call itself takes NO timeout parameter and applies no default: a caller
// bounds how long it is willing to wait entirely with its own ctx
// (context.WithTimeout/WithDeadline, or cancelling ctx some other way) —
// this is the Go equivalent of Python's `async with asyncio.timeout(...):`.
// Internally, Call awaits the correlated reply and, if ctx is done first,
// converts that into an *RPCTimeoutError — carrying
// FailureReason == FailureReasonRPCTimeout — before returning it, rather
// than letting a bare ctx.Err() reach the caller. This exists purely so
// every caller observes one consistent, typed, rpc_timeout-tagged error for
// this condition, matching the failure_reason vocabulary doc.go already
// documents for it.
//
// --------------------------------------------------------------------------
// ErrorResponse detection (Decision E: purely by Any type_url)
// --------------------------------------------------------------------------
//
// Call never asks the responder for an explicit "was this an error" flag:
// it detects an error reply purely from whether the correlated reply's Any
// payload's type_url identifies it as messagebus.envelope.v1.ErrorResponse
// (reply.Payload.MessageIs(&envelopev1.ErrorResponse{})) — the ENVELOPE
// artifact's own type, never a business type. If so, it unpacks that
// ErrorResponse and returns an *RPCError carrying it, verbatim. Otherwise it
// unpacks the reply into TResp (the caller's expected response type,
// supplied as Call's second generic type parameter — see Call's own doc
// comment for why Go needs this spelled out explicitly, unlike Python's
// response_class runtime argument).

// ErrorResponseMessageType is messagebus.envelope.v1.ErrorResponse's own
// fully-qualified proto name — the Message.MessageType/Any type_url an
// auto-translated error reply always carries. Exposed so a caller (or test)
// never needs to hardcode the string literal.
var ErrorResponseMessageType = protoFullName[*envelopev1.ErrorResponse]()

// FailureReasonRPCTimeout is the failure_reason vocabulary value
// (doc.go) an *RPCTimeoutError always carries: an RPC framework's watchdog
// (here: the caller's own ctx) gave up waiting for a reply within its
// configured deadline. Non-terminal, in-flight-hop reason — see doc.go.
const FailureReasonRPCTimeout = "rpc_timeout"

// FailureReasonReplyUndeliverable is the failure_reason vocabulary value
// (doc.go) an *ReplyUndeliverableError always carries: an RPC handler
// produced a reply, but publishing it to Message.ReplyTo itself failed.
// Non-terminal, in-flight-hop reason — see doc.go.
const FailureReasonReplyUndeliverable = "reply_undeliverable"

// ReplyTransport is the CALLER-side capability an adapter's Publisher must
// additionally provide to support Call: Decision E's reply-queue scheme,
// reduced to exactly the three operations Call needs. Zero broker
// dependency lives here — see bus/rabbitmq/reply.go for this codebase's one
// implementation.
type ReplyTransport interface {
	// ReplyDestination returns the destination (routing key / topic /
	// subject) this transport's shared reply queue is reachable at — the
	// value Call stamps onto the outgoing request's Message.ReplyTo.
	// Lazily establishes that queue on first call, idempotently, and
	// returns the same value on every subsequent call for the lifetime of
	// the underlying connection.
	ReplyDestination(ctx context.Context) (string, error)

	// RegisterReply reserves a reply slot for correlationID and returns a
	// receive-only, SIZE-1 BUFFERED channel that this transport's own
	// shared reply-consumer resolves (via a single, guarded, non-blocking
	// send) with the correlated reply Message once it arrives. MUST be
	// called — and its returned channel fully registered — BEFORE the
	// corresponding request is published, so a reply that arrives unusually
	// fast can never race ahead of slot registration.
	//
	// The size-1 buffer is REQUIRED, not incidental: it guarantees that the
	// shared reply-consumer's resolving send can never block even if the
	// caller that registered this slot has already timed out/gone — see
	// ReleaseReply and this package's rpc.go doc comment, "abandoned-call
	// safety".
	RegisterReply(ctx context.Context, correlationID string) (<-chan Message, error)

	// ReleaseReply releases the reply slot reserved by RegisterReply, if
	// any. Idempotent — safe to call for a slot that was already resolved,
	// already released, or never registered at all. Deliberately
	// SYNCHRONOUS and non-blocking: Call calls this unconditionally from a
	// deferred call covering every exit path (success, publish failure, and
	// caller-driven ctx cancellation/timeout alike), and a plain,
	// non-blocking call is what guarantees that cleanup can never itself
	// hang or race against a caller that is already unwinding.
	ReleaseReply(correlationID string)
}

// RPCPublisher is the combined capability Call requires of its publisher
// argument: ordinary publish (Publisher) plus the caller-side reply-
// transport seam (ReplyTransport) above. Any adapter Publisher that
// additionally implements ReplyTransport satisfies this interface and can
// be passed to Call directly (e.g. *rabbitmq.Publisher).
type RPCPublisher interface {
	Publisher
	ReplyTransport
}

// ReplyPublisher is the RESPONDER-side capability RegisterRPCHandler's
// generated adapter requires of the publisher it is given, to send an RPC
// reply. See bus/rabbitmq/publisher.go's PublishReply method for why this
// must be a distinct operation from ordinary Publish on that adapter
// specifically: the destination is always a caller's already-declared
// reply queue, which a responder must never attempt to (re)declare under
// its own, different topology conventions.
type ReplyPublisher interface {
	// PublishReply publishes msg to destination (a caller's
	// ReplyDestination() value) with NO per-destination topology
	// auto-declare.
	PublishReply(ctx context.Context, destination string, msg Message) error
}

// RPCError is returned by Call when the correlated reply's Any payload's
// type_url identifies it as messagebus.envelope.v1.ErrorResponse rather
// than the caller's expected response type — i.e. the RPC handler on the
// responder side returned an error (see RegisterRPCHandler) instead of a
// response value. Carries that *envelopev1.ErrorResponse verbatim
// (Code/Message/Details), already unpacked — never as a raw Any. See
// AsRPCError for the helper that recovers it from an arbitrary error chain.
type RPCError struct {
	ErrorResponse *envelopev1.ErrorResponse
}

func (e *RPCError) Error() string {
	return fmt.Sprintf(
		"bus: rpc call failed with ErrorResponse (code=%q): %s",
		e.ErrorResponse.GetCode(), e.ErrorResponse.GetMessage(),
	)
}

// RPCTimeoutError is returned by Call when the awaited reply never arrived
// before the CALLER's own ctx deadline/cancellation fired. See this file's
// doc comment, "Timeout" section, for the full rationale. FailureReason is
// always FailureReasonRPCTimeout — the same stable, machine-readable
// vocabulary value doc.go documents for exactly this case.
type RPCTimeoutError struct {
	Destination   string
	CorrelationID string
	FailureReason string
}

func (e *RPCTimeoutError) Error() string {
	return fmt.Sprintf(
		"bus: rpc call to %q timed out waiting for a reply (correlation_id=%q)",
		e.Destination, e.CorrelationID,
	)
}

// newRPCTimeoutError builds an *RPCTimeoutError with FailureReason already
// populated, so every call site agrees on the vocabulary value.
func newRPCTimeoutError(destination, correlationID string) *RPCTimeoutError {
	return &RPCTimeoutError{
		Destination:   destination,
		CorrelationID: correlationID,
		FailureReason: FailureReasonRPCTimeout,
	}
}

// UnexpectedReplyTypeError is returned by Call when a correlated reply's
// Any payload is neither the caller's expected response type NOR
// messagebus.envelope.v1.ErrorResponse — a schema mismatch between caller
// and responder, or a responder that replied with an unrelated message
// entirely. Distinct from RPCError, which is reserved for a responder-side
// handler's OWN, deliberate ErrorResponse reply.
type UnexpectedReplyTypeError struct {
	Expected      string
	ActualTypeURL string
}

func (e *UnexpectedReplyTypeError) Error() string {
	return fmt.Sprintf(
		"bus: rpc reply payload (type_url=%q) is neither %q nor %q",
		e.ActualTypeURL, e.Expected, ErrorResponseMessageType,
	)
}

// ReplyUndeliverableError is returned by a RegisterRPCHandler-registered
// handler's generated adapter when publishing its reply (a success value OR
// an auto-translated ErrorResponse alike) fails. Deliberately NOT
// constructed via Reject: per doc.go's vocabulary, reply_undeliverable is a
// non-terminal, in-flight-hop reason (the publish attempt may well succeed
// on a subsequent delivery attempt), so this is an ORDINARY error — it
// escalates through the exact same retry/dead-letter-stage machinery as any
// other transient Handler failure (doc.go section 1: Nack).
type ReplyUndeliverableError struct {
	Destination   string
	CorrelationID string
	FailureReason string
	Cause         error
}

func (e *ReplyUndeliverableError) Error() string {
	return fmt.Sprintf(
		"bus: could not publish rpc reply to %q (correlation_id=%q): %v",
		e.Destination, e.CorrelationID, e.Cause,
	)
}

func (e *ReplyUndeliverableError) Unwrap() error { return e.Cause }

func newReplyUndeliverableError(destination, correlationID string, cause error) *ReplyUndeliverableError {
	return &ReplyUndeliverableError{
		Destination:   destination,
		CorrelationID: correlationID,
		FailureReason: FailureReasonReplyUndeliverable,
		Cause:         cause,
	}
}

// RPCHandlerError is an optional error type an RPC handler MAY return
// instead of any other error type, to control exactly what Code/Details
// land on the auto-translated ErrorResponse reply (Message is always this
// error's own Error() text) — mirrors Reject's reason parameter. Returning
// any OTHER error type from an RPC handler still auto-translates into a
// reply (see exceptionToErrorResponsePayload, which falls back to the
// error's own reflected type name as Code); application code is never
// REQUIRED to construct this to get correct RPC error-reply behavior, and
// never builds an *envelopev1.ErrorResponse by hand either way.
type RPCHandlerError struct {
	Code    string
	Message string
	Details string
}

func (e *RPCHandlerError) Error() string { return e.Message }

// AsRPCError reports whether err is (or wraps, via Unwrap) an *RPCError,
// returning its *envelopev1.ErrorResponse if so, or nil/false otherwise.
// Mirrors this package's existing IsReject/IsDecodeError helpers (both
// built on errors.As) exactly.
func AsRPCError(err error) (*envelopev1.ErrorResponse, bool) {
	var rpcErr *RPCError
	if errors.As(err, &rpcErr) {
		return rpcErr.ErrorResponse, true
	}
	return nil, false
}

// --------------------------------------------------------------------------
// Caller side: Call
// --------------------------------------------------------------------------

// Call publishes req to destination as an RPC request and awaits its
// correlated reply, returning the reply unpacked into TResp.
//
// Unlike Python's call(publisher, destination, req, response_class), Go has
// no way to infer a return-only type parameter from usage, so a caller must
// supply BOTH type parameters explicitly at the call site, e.g.:
//
//	resp, err := bus.Call[*mypb.FooRequest, *mypb.FooResponse](ctx, pub, "svc.foo", req)
//
// This is the direct Go-idiom analogue of Python's explicit response_class
// argument (Decision E point 5): TResp is supplied as a generic type
// parameter, exactly like RegisterHandler[T]/Publish[T] already require in
// typed.go, rather than as a runtime type value — there is no separate
// response-class argument to pass.
//
// Builds a fresh envelope Message wrapping req (Any-packed, MessageType
// from req's own descriptor, a fresh canonical ID, CreatedAt = now UTC)
// with ReplyTo set to publisher.ReplyDestination(ctx) and a fresh
// CorrelationID, then:
//
//  1. Reserves a reply slot for that CorrelationID (publisher.RegisterReply)
//     BEFORE publishing, so a fast reply can never race ahead of slot
//     registration.
//  2. Publishes the request.
//  3. Awaits the reply slot, racing it against ctx.Done().
//  4. Releases the slot unconditionally (deferred), regardless of how this
//     call exits.
//
// If the reply's Any payload's type_url identifies it as
// messagebus.envelope.v1.ErrorResponse, returns an *RPCError carrying it —
// this is the ONLY branch on the reply's shape either this function or its
// caller ever needs; there is no manual ErrorResponse checking in the happy
// path. If the reply's payload is neither TResp nor ErrorResponse, returns
// an *UnexpectedReplyTypeError. If the reply never arrives before ctx is
// done, returns an *RPCTimeoutError — see this file's doc comment, "Timeout"
// section. Any other error publisher.Publish itself returns propagates
// unchanged (the slot is still released).
func Call[TReq, TResp proto.Message](ctx context.Context, publisher RPCPublisher, destination string, req TReq) (TResp, error) {
	var zero TResp

	replyTo, err := publisher.ReplyDestination(ctx)
	if err != nil {
		return zero, err
	}

	correlationID := NewMessageID()
	replyCh, err := publisher.RegisterReply(ctx, correlationID)
	if err != nil {
		return zero, err
	}
	defer publisher.ReleaseReply(correlationID)

	payload, err := anypb.New(req)
	if err != nil {
		return zero, fmt.Errorf("bus: pack rpc request payload: %w", err)
	}

	msg := Message{
		ID:            NewMessageID(),
		MessageType:   string(payload.MessageName()),
		Payload:       payload,
		CreatedAt:     time.Now().UTC(),
		ReplyTo:       replyTo,
		CorrelationID: correlationID,
	}

	if err := publisher.Publish(ctx, destination, msg); err != nil {
		return zero, err
	}

	select {
	case <-ctx.Done():
		return zero, newRPCTimeoutError(destination, correlationID)
	case reply, ok := <-replyCh:
		if !ok {
			return zero, newRPCTimeoutError(destination, correlationID)
		}
		return unpackReply[TResp](reply)
	}
}

// unpackReply implements Call's reply-shape branching: ErrorResponse
// auto-detection by Any type_url, falling back to unpacking into TResp, and
// finally UnexpectedReplyTypeError for anything else. See this file's doc
// comment, "ErrorResponse detection" section.
func unpackReply[TResp proto.Message](reply Message) (TResp, error) {
	var zero TResp
	expected := protoFullName[TResp]()

	if reply.Payload == nil {
		return zero, &UnexpectedReplyTypeError{Expected: expected, ActualTypeURL: ""}
	}

	if reply.Payload.MessageIs(&envelopev1.ErrorResponse{}) {
		errResp := &envelopev1.ErrorResponse{}
		if err := reply.Payload.UnmarshalTo(errResp); err != nil {
			return zero, &UnexpectedReplyTypeError{Expected: expected, ActualTypeURL: reply.Payload.GetTypeUrl()}
		}
		return zero, &RPCError{ErrorResponse: errResp}
	}

	target := newProtoMessage[TResp]()
	if err := reply.Payload.UnmarshalTo(target); err != nil {
		return zero, &UnexpectedReplyTypeError{Expected: expected, ActualTypeURL: reply.Payload.GetTypeUrl()}
	}
	return target, nil
}

// --------------------------------------------------------------------------
// Responder side: RegisterRPCHandler
// --------------------------------------------------------------------------

// rpcHandlerAdapter adapts one RPC handler (func(ctx, TReq) (TResp, error))
// into the core untyped Handler seam (consumer.go), exactly like
// typedHandlerAdapter (typed.go) for the request-unpacking half, PLUS the
// reply side: after the wrapped handler returns a value or an error,
// publishes a reply to the incoming Message.ReplyTo under the SAME
// CorrelationID.
type rpcHandlerAdapter[TReq, TResp proto.Message] struct {
	handler func(ctx context.Context, req TReq) (TResp, error)
	pub     ReplyPublisher
}

// handle implements the Handler signature. A payload-unpack failure
// (message.Payload does not actually hold a TReq) is NOT auto-translated
// into an error reply: it returns a terminal Reject("payload_decode_error",
// ...) error, mirroring typedHandlerAdapter.handle exactly (terminal
// poison, the wrapped handler never invoked, RPC translation never
// reached) — a caller of Call in that scenario simply observes
// *RPCTimeoutError rather than a structured ErrorResponse, since the
// request never reached a point where a well-typed TReq existed to inform
// any specific error content.
//
// If msg.ReplyTo is empty (a non-RPC caller published straight to an
// RPC-registered handler), this behaves exactly like typedHandlerAdapter: a
// returned response value is silently discarded (there is nowhere to send
// it), and a returned error simply propagates for ordinary Nack/Reject
// handling — no reply is ever attempted (never a reply into a void).
func (a rpcHandlerAdapter[TReq, TResp]) handle(ctx context.Context, msg Message) error {
	if msg.Payload == nil {
		return Reject("payload_decode_error", errors.New("bus: message payload is absent"))
	}

	target := newProtoMessage[TReq]()
	if err := msg.Payload.UnmarshalTo(target); err != nil {
		return Reject("payload_decode_error", err)
	}

	resp, handlerErr := a.handler(ctx, target)
	if handlerErr != nil {
		if msg.ReplyTo == "" {
			return handlerErr
		}
		payload, err := exceptionToErrorResponsePayload(handlerErr)
		if err != nil {
			return err
		}
		return a.sendReply(ctx, msg, payload)
	}

	if msg.ReplyTo == "" {
		return nil
	}

	payload, err := anypb.New(resp)
	if err != nil {
		return fmt.Errorf("bus: pack rpc response payload: %w", err)
	}
	return a.sendReply(ctx, msg, payload)
}

// sendReply publishes one RPC reply (success value OR auto-translated
// ErrorResponse alike) to msg.ReplyTo under msg.CorrelationID, translating
// any publish failure into a *ReplyUndeliverableError — a distinct,
// PLAIN (non-poison, retryable) error, per this file's doc comment on that
// type.
func (a rpcHandlerAdapter[TReq, TResp]) sendReply(ctx context.Context, msg Message, payload *anypb.Any) error {
	reply := Message{
		ID:            NewMessageID(),
		MessageType:   string(payload.MessageName()),
		Payload:       payload,
		CreatedAt:     time.Now().UTC(),
		CorrelationID: msg.CorrelationID,
	}
	if err := a.pub.PublishReply(ctx, msg.ReplyTo, reply); err != nil {
		return newReplyUndeliverableError(msg.ReplyTo, msg.CorrelationID, err)
	}
	return nil
}

// exceptionToErrorResponsePayload translates a handler-returned error into
// an Any-packed *envelopev1.ErrorResponse — the ONE place application
// errors are ever turned into this envelope-artifact type. See
// RPCHandlerError for how a handler can control Code/Details precisely; any
// other error type falls back to Code = errorTypeName(err), Details = "".
func exceptionToErrorResponsePayload(handlerErr error) (*anypb.Any, error) {
	errResp := &envelopev1.ErrorResponse{Message: handlerErr.Error()}

	var rpcHandlerErr *RPCHandlerError
	if errors.As(handlerErr, &rpcHandlerErr) {
		errResp.Code = rpcHandlerErr.Code
		errResp.Details = rpcHandlerErr.Details
	} else {
		errResp.Code = errorTypeName(handlerErr)
	}

	payload, err := anypb.New(errResp)
	if err != nil {
		return nil, fmt.Errorf("bus: pack rpc ErrorResponse payload: %w", err)
	}
	return payload, nil
}

// errorTypeName reflects err's underlying concrete type name (its pointee's
// name, if err is a pointer — which every error type in this package is),
// used as an auto-translated ErrorResponse's default Code when the handler
// did not return an *RPCHandlerError. This is the Go-idiom analogue of
// Python's type(exc).__name__: Go errors have no language-level "class
// name" the way Python exceptions do, so this recovers the closest
// equivalent via reflection rather than via a fully-qualified %T string
// (which would additionally, and unhelpfully, include the package path).
func errorTypeName(err error) string {
	t := reflect.TypeOf(err)
	for t != nil && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t == nil {
		return "error"
	}
	return t.Name()
}

// RegisterRPCHandler registers handler — an RPC handler returning (or
// erroring) a TResp value instead of returning nothing — to process every
// delivered Message whose MessageType equals TReq's fully-qualified proto
// message name, exactly like RegisterHandler (typed.go), but additionally
// publishing a reply (success value OR auto-translated ErrorResponse) to
// the incoming message's ReplyTo, under its own CorrelationID, via pub —
// see rpcHandlerAdapter for the full contract.
//
// Returns an error if handler or pub is nil, or whatever reg.Register
// itself returns — most notably ErrHandlerAlreadyRegistered if a handler
// (typed, RPC, or untyped) has already been registered under TReq's FQN;
// RegisterRPCHandler does not special-case or wrap that error, it is the
// seam's existing duplicate-registration error, unchanged.
func RegisterRPCHandler[TReq, TResp proto.Message](reg *HandlerRegistry, handler func(ctx context.Context, req TReq) (TResp, error), pub ReplyPublisher) error {
	if handler == nil {
		return errors.New("bus: handler must not be nil")
	}
	if pub == nil {
		return errors.New("bus: publisher must not be nil")
	}

	adapter := rpcHandlerAdapter[TReq, TResp]{handler: handler, pub: pub}
	return reg.Register(protoFullName[TReq](), adapter.handle)
}
