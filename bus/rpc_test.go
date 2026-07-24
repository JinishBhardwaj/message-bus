package bus

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	// Like typed_test.go, this file exercises Call/RegisterRPCHandler against
	// real generated proto.Message types, using only business-agnostic
	// google.golang.org/protobuf well-known types (wrapperspb) for req/resp
	// payloads, plus the envelope contract's own ErrorResponse type (never a
	// business type) for ErrorResponse-detection tests — this package (and
	// this module) has zero dependency on any concrete business message
	// type, per bus/doc.go and go.mod.
	envelopev1 "github.com/JinishBhardwaj/message-bus-contracts/envelope/gen/go/messagebus/envelope/v1"
	anypb "google.golang.org/protobuf/types/known/anypb"
	wrapperspb "google.golang.org/protobuf/types/known/wrapperspb"
)

const int32ValueFQN = "google.protobuf.Int32Value"

// fakeRPCPublisher is a minimal in-memory RPCPublisher test double: it
// records every Publish call, and lets a test drive RegisterReply's
// returned channel directly to simulate a shared reply-consumer resolving
// (or never resolving) a slot — without any broker. Mirrors fakePublisher
// (typed_test.go) plus the ReplyTransport seam this file's tests need.
type fakeRPCPublisher struct {
	mu sync.Mutex

	destination string
	published   []Message
	publishErr  error

	replyDestination string
	replyDestErr     error

	registerErr error
	pending     map[string]chan Message

	registeredCorrelationIDs []string
}

func newFakeRPCPublisher() *fakeRPCPublisher {
	return &fakeRPCPublisher{
		replyDestination: "reply.dest",
		pending:          make(map[string]chan Message),
	}
}

func (f *fakeRPCPublisher) Publish(ctx context.Context, destination string, msg Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.publishErr != nil {
		return f.publishErr
	}
	f.destination = destination
	f.published = append(f.published, msg)
	return nil
}

func (f *fakeRPCPublisher) ReplyDestination(ctx context.Context) (string, error) {
	if f.replyDestErr != nil {
		return "", f.replyDestErr
	}
	return f.replyDestination, nil
}

func (f *fakeRPCPublisher) RegisterReply(ctx context.Context, correlationID string) (<-chan Message, error) {
	if f.registerErr != nil {
		return nil, f.registerErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	ch := make(chan Message, 1)
	f.pending[correlationID] = ch
	f.registeredCorrelationIDs = append(f.registeredCorrelationIDs, correlationID)
	return ch, nil
}

func (f *fakeRPCPublisher) ReleaseReply(correlationID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.pending, correlationID)
}

// resolve simulates the shared reply-consumer resolving correlationID's
// slot with reply — a single, guarded, non-blocking send exactly like the
// real adapter's consumer loop (bus/rabbitmq/reply.go), so this test double
// exercises the exact same "abandoned call must never block" contract.
func (f *fakeRPCPublisher) resolve(correlationID string, reply Message) (sent bool) {
	f.mu.Lock()
	ch, ok := f.pending[correlationID]
	if ok {
		delete(f.pending, correlationID)
	}
	f.mu.Unlock()
	if !ok {
		return false
	}
	select {
	case ch <- reply:
		return true
	default:
		return false
	}
}

func (f *fakeRPCPublisher) lastPublished() Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.published[len(f.published)-1]
}

func (f *fakeRPCPublisher) pendingCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.pending)
}

var _ RPCPublisher = (*fakeRPCPublisher)(nil)

// fakeReplyPublisher is a minimal ReplyPublisher test double for
// RegisterRPCHandler tests.
type fakeReplyPublisher struct {
	mu          sync.Mutex
	destination string
	published   []Message
	err         error
}

func (f *fakeReplyPublisher) PublishReply(ctx context.Context, destination string, msg Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.destination = destination
	f.published = append(f.published, msg)
	return nil
}

func (f *fakeReplyPublisher) lastPublished() Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.published[len(f.published)-1]
}

var _ ReplyPublisher = (*fakeReplyPublisher)(nil)

// --------------------------------------------------------------------------
// Call: correlation match / happy path
// --------------------------------------------------------------------------

func TestCall_CorrelationMatch_HappyPath(t *testing.T) {
	pub := newFakeRPCPublisher()

	req := wrapperspb.String("ping")
	respWant := wrapperspb.Int32(42)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			pub.mu.Lock()
			n := len(pub.registeredCorrelationIDs)
			pub.mu.Unlock()
			if n > 0 {
				break
			}
			time.Sleep(time.Millisecond)
		}
		pub.mu.Lock()
		correlationID := pub.registeredCorrelationIDs[0]
		pub.mu.Unlock()

		payload, err := anypb.New(respWant)
		if err != nil {
			t.Errorf("anypb.New: %v", err)
			return
		}
		reply := Message{
			ID:            NewMessageID(),
			MessageType:   string(payload.MessageName()),
			Payload:       payload,
			CorrelationID: correlationID,
		}
		if ok := pub.resolve(correlationID, reply); !ok {
			t.Errorf("expected resolve to find a pending slot for %q", correlationID)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	resp, err := Call[*wrapperspb.StringValue, *wrapperspb.Int32Value](ctx, pub, "svc.echo", req)
	<-done
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	if resp.GetValue() != 42 {
		t.Fatalf("resp.Value = %d, want 42", resp.GetValue())
	}

	sentMsg := pub.lastPublished()
	if sentMsg.ReplyTo != pub.replyDestination {
		t.Fatalf("ReplyTo = %q, want %q", sentMsg.ReplyTo, pub.replyDestination)
	}
	if sentMsg.CorrelationID == "" {
		t.Fatalf("expected a non-empty CorrelationID stamped onto the request")
	}
	if sentMsg.MessageType != stringValueFQN {
		t.Fatalf("MessageType = %q, want %q", sentMsg.MessageType, stringValueFQN)
	}

	if pub.pendingCount() != 0 {
		t.Fatalf("expected the reply slot to be released after Call returns, pending count = %d", pub.pendingCount())
	}
}

func TestCall_RegistersSlotBeforePublishing(t *testing.T) {
	pub := newFakeRPCPublisher()
	// publishErr set so Publish always fails — if RegisterReply were called
	// AFTER Publish, a failing Publish would mean no slot is ever
	// registered. Assert the slot WAS registered regardless.
	pub.publishErr = errors.New("boom")

	req := wrapperspb.String("ping")
	ctx := context.Background()
	_, err := Call[*wrapperspb.StringValue, *wrapperspb.Int32Value](ctx, pub, "svc.echo", req)
	if !errors.Is(err, pub.publishErr) {
		t.Fatalf("expected the underlying Publish error to propagate, got %v", err)
	}
	if len(pub.registeredCorrelationIDs) != 1 {
		t.Fatalf("expected RegisterReply to have been called exactly once before Publish, got %d calls", len(pub.registeredCorrelationIDs))
	}
	// The slot must still be released even though Publish failed.
	if pub.pendingCount() != 0 {
		t.Fatalf("expected the reply slot to be released after a failed Publish, pending count = %d", pub.pendingCount())
	}
}

// --------------------------------------------------------------------------
// Reply-slot lifecycle / abandoned-call safety
// --------------------------------------------------------------------------

func TestCall_AbandonedCall_ResolveNeverBlocks(t *testing.T) {
	pub := newFakeRPCPublisher()

	req := wrapperspb.String("ping")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	_, err := Call[*wrapperspb.StringValue, *wrapperspb.Int32Value](ctx, pub, "svc.echo", req)
	var timeoutErr *RPCTimeoutError
	if !errors.As(err, &timeoutErr) {
		t.Fatalf("expected *RPCTimeoutError, got %v", err)
	}

	correlationID := timeoutErr.CorrelationID

	// The caller has already timed out and Call has returned (releasing the
	// slot). A "reply" arriving after the fact must find no pending slot —
	// resolve must report ok == false, and (critically) must never block
	// regardless.
	done := make(chan bool, 1)
	go func() {
		done <- pub.resolve(correlationID, Message{CorrelationID: correlationID})
	}()

	select {
	case ok := <-done:
		if ok {
			t.Fatalf("expected resolve to find no pending slot for an already-abandoned/released call")
		}
	case <-time.After(time.Second):
		t.Fatalf("resolve blocked on an abandoned call's slot — abandoned-call safety violated")
	}
}

func TestCall_AbandonedCall_LateResolveDoesNotBlockEvenIfSlotStillRegistered(t *testing.T) {
	// Directly exercises the size-1-buffer guarantee documented on
	// ReplyTransport.RegisterReply: even if a slot is (hypothetically)
	// resolved without ever being released first, the resolving send must
	// not block.
	pub := newFakeRPCPublisher()
	ch, err := pub.RegisterReply(context.Background(), "abandoned-1")
	if err != nil {
		t.Fatalf("RegisterReply: %v", err)
	}
	_ = ch // simulate the caller having already stopped reading from it

	done := make(chan bool, 1)
	go func() {
		done <- pub.resolve("abandoned-1", Message{CorrelationID: "abandoned-1"})
	}()

	select {
	case ok := <-done:
		if !ok {
			t.Fatalf("expected the first resolve on a still-registered slot to succeed")
		}
	case <-time.After(time.Second):
		t.Fatalf("resolve blocked sending into a size-1 buffered channel — abandoned-call safety violated")
	}

	// A second resolve for the same correlation_id must find nothing (the
	// slot already having been popped by the first resolve above) and, per
	// the guard, must not block either.
	done2 := make(chan bool, 1)
	go func() {
		done2 <- pub.resolve("abandoned-1", Message{CorrelationID: "abandoned-1"})
	}()
	select {
	case ok := <-done2:
		if ok {
			t.Fatalf("expected the second resolve to find no pending slot (guarded, already resolved)")
		}
	case <-time.After(time.Second):
		t.Fatalf("second resolve blocked — guard against double-resolve is broken")
	}
}

// --------------------------------------------------------------------------
// ctx cancellation/deadline -> RPCTimeoutError
// --------------------------------------------------------------------------

func TestCall_CtxDeadlineExceeded_ReturnsRPCTimeoutError(t *testing.T) {
	pub := newFakeRPCPublisher()
	req := wrapperspb.String("ping")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	_, err := Call[*wrapperspb.StringValue, *wrapperspb.Int32Value](ctx, pub, "svc.echo", req)
	var timeoutErr *RPCTimeoutError
	if !errors.As(err, &timeoutErr) {
		t.Fatalf("expected *RPCTimeoutError, got %v", err)
	}
	if timeoutErr.FailureReason != FailureReasonRPCTimeout {
		t.Fatalf("FailureReason = %q, want %q", timeoutErr.FailureReason, FailureReasonRPCTimeout)
	}
	if timeoutErr.Destination != "svc.echo" {
		t.Fatalf("Destination = %q, want %q", timeoutErr.Destination, "svc.echo")
	}
}

func TestCall_CtxCancelled_ReturnsRPCTimeoutError(t *testing.T) {
	pub := newFakeRPCPublisher()
	req := wrapperspb.String("ping")

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()

	_, err := Call[*wrapperspb.StringValue, *wrapperspb.Int32Value](ctx, pub, "svc.echo", req)
	var timeoutErr *RPCTimeoutError
	if !errors.As(err, &timeoutErr) {
		t.Fatalf("expected *RPCTimeoutError, got %v", err)
	}
}

// --------------------------------------------------------------------------
// ErrorResponse auto-detect via type_url -> RPCError, and AsRPCError unwrap
// --------------------------------------------------------------------------

func TestCall_ErrorResponseReply_ReturnsRPCError(t *testing.T) {
	pub := newFakeRPCPublisher()
	req := wrapperspb.String("ping")

	go func() {
		for {
			pub.mu.Lock()
			n := len(pub.registeredCorrelationIDs)
			pub.mu.Unlock()
			if n > 0 {
				break
			}
			time.Sleep(time.Millisecond)
		}
		pub.mu.Lock()
		correlationID := pub.registeredCorrelationIDs[0]
		pub.mu.Unlock()

		errResp := &envelopev1.ErrorResponse{Code: "not_found", Message: "no such thing", Details: "d"}
		payload, err := anypb.New(errResp)
		if err != nil {
			t.Errorf("anypb.New: %v", err)
			return
		}
		reply := Message{Payload: payload, CorrelationID: correlationID}
		pub.resolve(correlationID, reply)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err := Call[*wrapperspb.StringValue, *wrapperspb.Int32Value](ctx, pub, "svc.echo", req)
	if err == nil {
		t.Fatalf("expected an error")
	}

	var rpcErr *RPCError
	if !errors.As(err, &rpcErr) {
		t.Fatalf("expected *RPCError, got %v", err)
	}
	if rpcErr.ErrorResponse.GetCode() != "not_found" {
		t.Fatalf("Code = %q, want %q", rpcErr.ErrorResponse.GetCode(), "not_found")
	}

	// AsRPCError must recover the same ErrorResponse, unwrapping exactly
	// like IsReject/IsDecodeError.
	got, ok := AsRPCError(err)
	if !ok {
		t.Fatalf("expected AsRPCError to report true")
	}
	if got.GetMessage() != "no such thing" {
		t.Fatalf("AsRPCError message = %q, want %q", got.GetMessage(), "no such thing")
	}

	wrapped := errors.Join(errors.New("context"), err)
	got2, ok2 := AsRPCError(wrapped)
	if !ok2 || got2.GetCode() != "not_found" {
		t.Fatalf("expected AsRPCError to walk an errors.Join chain, got ok=%v got=%v", ok2, got2)
	}
}

func TestAsRPCError_NonRPCError_ReturnsFalse(t *testing.T) {
	_, ok := AsRPCError(errors.New("plain error"))
	if ok {
		t.Fatalf("expected AsRPCError to report false for a non-RPCError")
	}
	_, ok = AsRPCError(nil)
	if ok {
		t.Fatalf("expected AsRPCError to report false for a nil error")
	}
}

// --------------------------------------------------------------------------
// UnexpectedReplyTypeError: reply is neither TResp nor ErrorResponse
// --------------------------------------------------------------------------

func TestCall_UnexpectedReplyType(t *testing.T) {
	pub := newFakeRPCPublisher()
	req := wrapperspb.String("ping")

	go func() {
		for {
			pub.mu.Lock()
			n := len(pub.registeredCorrelationIDs)
			pub.mu.Unlock()
			if n > 0 {
				break
			}
			time.Sleep(time.Millisecond)
		}
		pub.mu.Lock()
		correlationID := pub.registeredCorrelationIDs[0]
		pub.mu.Unlock()

		// A BoolValue reply where the caller expects an Int32Value AND it is
		// not an ErrorResponse either.
		payload, err := anypb.New(wrapperspb.Bool(true))
		if err != nil {
			t.Errorf("anypb.New: %v", err)
			return
		}
		reply := Message{Payload: payload, CorrelationID: correlationID}
		pub.resolve(correlationID, reply)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err := Call[*wrapperspb.StringValue, *wrapperspb.Int32Value](ctx, pub, "svc.echo", req)
	var unexpected *UnexpectedReplyTypeError
	if !errors.As(err, &unexpected) {
		t.Fatalf("expected *UnexpectedReplyTypeError, got %v", err)
	}
	if unexpected.Expected != int32ValueFQN {
		t.Fatalf("Expected = %q, want %q", unexpected.Expected, int32ValueFQN)
	}
}

// --------------------------------------------------------------------------
// RegisterRPCHandler: success reply, error translation, RPCHandlerError
// passthrough, default code = error type name, payload_decode_error bypass,
// empty reply_to discard/re-raise.
// --------------------------------------------------------------------------

func TestRegisterRPCHandler_SuccessReply_PacksResponseUnderSameCorrelationID(t *testing.T) {
	reg := NewHandlerRegistry()
	replyPub := &fakeReplyPublisher{}

	handler := func(ctx context.Context, req *wrapperspb.StringValue) (*wrapperspb.Int32Value, error) {
		return wrapperspb.Int32(int32(len(req.GetValue()))), nil
	}
	if err := RegisterRPCHandler(reg, handler, replyPub); err != nil {
		t.Fatalf("RegisterRPCHandler: %v", err)
	}

	h, ok := reg.Lookup(stringValueFQN)
	if !ok {
		t.Fatalf("expected a handler registered under FQN %q", stringValueFQN)
	}

	payload, err := anypb.New(wrapperspb.String("hello"))
	if err != nil {
		t.Fatalf("anypb.New: %v", err)
	}
	incoming := Message{
		ID:            NewMessageID(),
		MessageType:   stringValueFQN,
		Payload:       payload,
		ReplyTo:       "reply.dest",
		CorrelationID: "corr-1",
	}
	if err := h(context.Background(), incoming); err != nil {
		t.Fatalf("handler: %v", err)
	}

	reply := replyPub.lastPublished()
	if replyPub.destination != "reply.dest" {
		t.Fatalf("PublishReply destination = %q, want %q", replyPub.destination, "reply.dest")
	}
	if reply.CorrelationID != "corr-1" {
		t.Fatalf("reply CorrelationID = %q, want %q", reply.CorrelationID, "corr-1")
	}
	if reply.MessageType != int32ValueFQN {
		t.Fatalf("reply MessageType = %q, want %q", reply.MessageType, int32ValueFQN)
	}

	var decoded wrapperspb.Int32Value
	if err := reply.Payload.UnmarshalTo(&decoded); err != nil {
		t.Fatalf("UnmarshalTo: %v", err)
	}
	if decoded.GetValue() != 5 {
		t.Fatalf("decoded.Value = %d, want 5", decoded.GetValue())
	}
}

func TestRegisterRPCHandler_HandlerError_TranslatesToErrorResponse_DefaultCode(t *testing.T) {
	reg := NewHandlerRegistry()
	replyPub := &fakeReplyPublisher{}

	wantErr := errors.New("boom")
	handler := func(ctx context.Context, req *wrapperspb.StringValue) (*wrapperspb.Int32Value, error) {
		return nil, wantErr
	}
	if err := RegisterRPCHandler(reg, handler, replyPub); err != nil {
		t.Fatalf("RegisterRPCHandler: %v", err)
	}

	h, _ := reg.Lookup(stringValueFQN)
	payload, _ := anypb.New(wrapperspb.String("hello"))
	incoming := Message{Payload: payload, ReplyTo: "reply.dest", CorrelationID: "corr-2"}

	if err := h(context.Background(), incoming); err != nil {
		t.Fatalf("handle should swallow the handler error once a reply is sent, got %v", err)
	}

	reply := replyPub.lastPublished()
	if reply.MessageType != ErrorResponseMessageType {
		t.Fatalf("reply MessageType = %q, want %q", reply.MessageType, ErrorResponseMessageType)
	}
	if reply.CorrelationID != "corr-2" {
		t.Fatalf("reply CorrelationID = %q, want %q", reply.CorrelationID, "corr-2")
	}

	var errResp envelopev1.ErrorResponse
	if err := reply.Payload.UnmarshalTo(&errResp); err != nil {
		t.Fatalf("UnmarshalTo ErrorResponse: %v", err)
	}
	if errResp.GetMessage() != "boom" {
		t.Fatalf("ErrorResponse.Message = %q, want %q", errResp.GetMessage(), "boom")
	}
	if errResp.GetCode() != errorTypeName(wantErr) {
		t.Fatalf("ErrorResponse.Code = %q, want default (error type name) %q", errResp.GetCode(), errorTypeName(wantErr))
	}
	if errResp.GetCode() == "" {
		t.Fatalf("expected a non-empty default Code")
	}
}

func TestRegisterRPCHandler_RPCHandlerError_CodeMessageDetailsPassthrough(t *testing.T) {
	reg := NewHandlerRegistry()
	replyPub := &fakeReplyPublisher{}

	handler := func(ctx context.Context, req *wrapperspb.StringValue) (*wrapperspb.Int32Value, error) {
		return nil, &RPCHandlerError{Code: "invalid_argument", Message: "bad input", Details: "field x required"}
	}
	if err := RegisterRPCHandler(reg, handler, replyPub); err != nil {
		t.Fatalf("RegisterRPCHandler: %v", err)
	}

	h, _ := reg.Lookup(stringValueFQN)
	payload, _ := anypb.New(wrapperspb.String("hello"))
	incoming := Message{Payload: payload, ReplyTo: "reply.dest", CorrelationID: "corr-3"}

	if err := h(context.Background(), incoming); err != nil {
		t.Fatalf("handle: %v", err)
	}

	var errResp envelopev1.ErrorResponse
	if err := replyPub.lastPublished().Payload.UnmarshalTo(&errResp); err != nil {
		t.Fatalf("UnmarshalTo ErrorResponse: %v", err)
	}
	if errResp.GetCode() != "invalid_argument" {
		t.Fatalf("Code = %q, want %q", errResp.GetCode(), "invalid_argument")
	}
	if errResp.GetMessage() != "bad input" {
		t.Fatalf("Message = %q, want %q", errResp.GetMessage(), "bad input")
	}
	if errResp.GetDetails() != "field x required" {
		t.Fatalf("Details = %q, want %q", errResp.GetDetails(), "field x required")
	}
}

func TestRegisterRPCHandler_ReplyUndeliverable_OnPublishReplyFailure(t *testing.T) {
	reg := NewHandlerRegistry()
	wantCause := errors.New("broker down")
	replyPub := &fakeReplyPublisher{err: wantCause}

	handler := func(ctx context.Context, req *wrapperspb.StringValue) (*wrapperspb.Int32Value, error) {
		return wrapperspb.Int32(1), nil
	}
	if err := RegisterRPCHandler(reg, handler, replyPub); err != nil {
		t.Fatalf("RegisterRPCHandler: %v", err)
	}

	h, _ := reg.Lookup(stringValueFQN)
	payload, _ := anypb.New(wrapperspb.String("hello"))
	incoming := Message{Payload: payload, ReplyTo: "reply.dest", CorrelationID: "corr-4"}

	err := h(context.Background(), incoming)
	var undeliverable *ReplyUndeliverableError
	if !errors.As(err, &undeliverable) {
		t.Fatalf("expected *ReplyUndeliverableError, got %v", err)
	}
	if undeliverable.FailureReason != FailureReasonReplyUndeliverable {
		t.Fatalf("FailureReason = %q, want %q", undeliverable.FailureReason, FailureReasonReplyUndeliverable)
	}
	if !errors.Is(err, wantCause) {
		t.Fatalf("expected the underlying publish-reply cause to be wrapped/unwrappable, got %v", err)
	}

	// Deliberately NOT a Reject (poison): reply_undeliverable is a plain,
	// retryable error, per doc.go's vocabulary and this file's contract.
	if _, isReject := IsReject(err); isReject {
		t.Fatalf("reply_undeliverable must NOT be a Reject/poison error")
	}
}

func TestRPCHandlerAdapter_PayloadDecodeError_BypassesRPCTranslation(t *testing.T) {
	reg := NewHandlerRegistry()
	replyPub := &fakeReplyPublisher{}

	called := false
	handler := func(ctx context.Context, req *wrapperspb.StringValue) (*wrapperspb.Int32Value, error) {
		called = true
		return wrapperspb.Int32(1), nil
	}
	if err := RegisterRPCHandler(reg, handler, replyPub); err != nil {
		t.Fatalf("RegisterRPCHandler: %v", err)
	}

	h, _ := reg.Lookup(stringValueFQN)
	// Payload holds an Int32Value, not the expected StringValue: a schema
	// mismatch (doc.go section 2 rule 1).
	mismatched, _ := anypb.New(wrapperspb.Int32(7))
	incoming := Message{Payload: mismatched, ReplyTo: "reply.dest", CorrelationID: "corr-5"}

	err := h(context.Background(), incoming)
	reason, ok := IsReject(err)
	if !ok {
		t.Fatalf("expected a Reject (terminal poison) error, got %v", err)
	}
	if reason != "payload_decode_error" {
		t.Fatalf("failure_reason = %q, want %q", reason, "payload_decode_error")
	}
	if called {
		t.Fatalf("the wrapped RPC handler must never be invoked when Any-unpack fails")
	}
	if len(replyPub.published) != 0 {
		t.Fatalf("expected no reply to be published on a payload_decode_error (RPC translation bypassed)")
	}
}

func TestRPCHandlerAdapter_EmptyReplyTo_SuccessDiscarded(t *testing.T) {
	reg := NewHandlerRegistry()
	replyPub := &fakeReplyPublisher{}

	called := false
	handler := func(ctx context.Context, req *wrapperspb.StringValue) (*wrapperspb.Int32Value, error) {
		called = true
		return wrapperspb.Int32(99), nil
	}
	if err := RegisterRPCHandler(reg, handler, replyPub); err != nil {
		t.Fatalf("RegisterRPCHandler: %v", err)
	}

	h, _ := reg.Lookup(stringValueFQN)
	payload, _ := anypb.New(wrapperspb.String("hello"))
	incoming := Message{Payload: payload, ReplyTo: "", CorrelationID: "corr-6"}

	if err := h(context.Background(), incoming); err != nil {
		t.Fatalf("handle: %v", err)
	}
	if !called {
		t.Fatalf("expected the handler to still be invoked even with an empty ReplyTo")
	}
	if len(replyPub.published) != 0 {
		t.Fatalf("expected the success result to be discarded (no reply published) when ReplyTo is empty")
	}
}

func TestRPCHandlerAdapter_EmptyReplyTo_ErrorReRaises(t *testing.T) {
	reg := NewHandlerRegistry()
	replyPub := &fakeReplyPublisher{}

	wantErr := errors.New("transient failure")
	handler := func(ctx context.Context, req *wrapperspb.StringValue) (*wrapperspb.Int32Value, error) {
		return nil, wantErr
	}
	if err := RegisterRPCHandler(reg, handler, replyPub); err != nil {
		t.Fatalf("RegisterRPCHandler: %v", err)
	}

	h, _ := reg.Lookup(stringValueFQN)
	payload, _ := anypb.New(wrapperspb.String("hello"))
	incoming := Message{Payload: payload, ReplyTo: "", CorrelationID: "corr-7"}

	err := h(context.Background(), incoming)
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected the handler error to re-raise unchanged (never a reply into a void), got %v", err)
	}
	if len(replyPub.published) != 0 {
		t.Fatalf("expected no reply attempt when ReplyTo is empty")
	}
}

func TestRegisterRPCHandler_NilHandlerOrPublisher(t *testing.T) {
	reg := NewHandlerRegistry()
	replyPub := &fakeReplyPublisher{}

	if err := RegisterRPCHandler[*wrapperspb.StringValue, *wrapperspb.Int32Value](reg, nil, replyPub); err == nil {
		t.Fatalf("expected an error registering a nil handler")
	}

	handler := func(ctx context.Context, req *wrapperspb.StringValue) (*wrapperspb.Int32Value, error) {
		return wrapperspb.Int32(1), nil
	}
	if err := RegisterRPCHandler[*wrapperspb.StringValue, *wrapperspb.Int32Value](reg, handler, nil); err == nil {
		t.Fatalf("expected an error registering a nil publisher")
	}
}

func TestRegisterRPCHandler_DuplicateFQN_ReturnsSeamError(t *testing.T) {
	reg := NewHandlerRegistry()
	replyPub := &fakeReplyPublisher{}
	handler := func(ctx context.Context, req *wrapperspb.StringValue) (*wrapperspb.Int32Value, error) {
		return wrapperspb.Int32(1), nil
	}
	if err := RegisterRPCHandler(reg, handler, replyPub); err != nil {
		t.Fatalf("first RegisterRPCHandler: %v", err)
	}
	err := RegisterRPCHandler(reg, handler, replyPub)
	if !errors.Is(err, ErrHandlerAlreadyRegistered) {
		t.Fatalf("expected ErrHandlerAlreadyRegistered, got %v", err)
	}
}

func TestErrorResponseMessageType_MatchesEnvelopeDescriptor(t *testing.T) {
	want := string((&envelopev1.ErrorResponse{}).ProtoReflect().Descriptor().FullName())
	if ErrorResponseMessageType != want {
		t.Fatalf("ErrorResponseMessageType = %q, want %q", ErrorResponseMessageType, want)
	}
}
