package harness

import (
	"context"
	"encoding/json"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	messagesv1 "github.com/JinishBhardwaj/message-bus-contracts/messages/gen/go/messagebus/messages/v1"
	"github.com/JinishBhardwaj/message-bus-golang/bus"
	"github.com/JinishBhardwaj/message-bus-golang/bus/rabbitmq"
)

// pingRequestType / pongResponseType are the fully-qualified proto message
// names bus.Publish[T]/bus.RegisterHandler[T] compute for
// messagesv1.PingRequest/PongResponse — derived from the generated type's
// own descriptor (never hardcoded here) so this file can never drift from
// what the bus library itself uses as Message.MessageType.
var (
	pingRequestType  = string(proto.MessageName(&messagesv1.PingRequest{}))
	pongResponseType = string(proto.MessageName(&messagesv1.PongResponse{}))
)

// xrtRetryTTLs is S3's short, harness-local override of
// rabbitmq.DefaultRetryStageTTLs (5m/1h/6h) so its tiered-retry/dead-letter
// scenarios complete in seconds. See doc.go's "S3 tiered-retry TTL
// coordination" section for the full rationale and the cross-agent
// coordination requirement this implies for python_helper.py's own Config.
var xrtRetryTTLs = []time.Duration{2 * time.Second, 3 * time.Second, 4 * time.Second}

// xrtRetryTTLsMSEnv sets python_helper.py's own MSGBUS_XRT_RETRY_TTLS_MS
// override (see that script's module doc comment, "Retry-stage TTL
// overrides (env vars)") to the millisecond-encoded form of xrtRetryTTLs,
// so BOTH sides of S3 resolve to the identical ordered TTL list — this is
// the concrete mechanism that satisfies doc.go's "S3 tiered-retry TTL
// coordination" cross-agent requirement, now that python_helper.py has
// confirmed it reads this exact environment variable. python_helper.py
// additionally defaults its own max_retries to len(retry_ttls) whenever
// MSGBUS_XRT_MAX_RETRIES is unset, so setting this alone is sufficient —
// no separate max_retries override is needed for the two sides' retry
// budgets to agree.
func xrtRetryTTLsMSEnv() string {
	parts := make([]string, len(xrtRetryTTLs))
	for i, d := range xrtRetryTTLs {
		parts[i] = strconv.FormatInt(d.Milliseconds(), 10)
	}
	return "MSGBUS_XRT_RETRY_TTLS_MS=" + strings.Join(parts, ",")
}

// alwaysFailedResult is python_helper.py's documented JSON shape for its
// `consume-ping` subcommand's fail_count=-1 ("always fail") mode:
// {"status": "always_failed", "handler_invocations": N}. Unlike every other
// subcommand's success path, this one is expected to be reached only after
// the message has been terminally parked (max_retries_exceeded) — the
// handler is invoked exactly once per delivery attempt under budget, never
// again once budget is exhausted, so handler_invocations == the number of
// configured retry stages under correct tiered-retry behavior.
type alwaysFailedResult struct {
	Status             string `json:"status"`
	HandlerInvocations int    `json:"handler_invocations"`
}

// consumePingResult is python_helper.py's documented success JSON shape for
// its `consume-ping` subcommand:
// {id, message_type, payload:{message}, retry_count, failure_reason}.
type consumePingResult struct {
	ID          string `json:"id"`
	MessageType string `json:"message_type"`
	Payload     struct {
		Message string `json:"message"`
	} `json:"payload"`
	RetryCount    int    `json:"retry_count"`
	FailureReason string `json:"failure_reason"`
}

// consumeUnregisteredResult is python_helper.py's documented JSON shape for
// its `consume-unregistered` subcommand: {status, deliveries}.
type consumeUnregisteredResult struct {
	Status     string `json:"status"`
	Deliveries int    `json:"deliveries"`
}

// TestDockerComposeSetup ensures Docker and docker-compose are available
// before the full suite (TestCrossLanguageRoundTrip) attempts to use them.
func TestDockerComposeSetup(t *testing.T) {
	requireXRT(t)

	if err := exec.Command("docker", "--version").Run(); err != nil {
		t.Fatalf("Docker not available: %v", err)
	}
	if err := exec.Command("docker", "compose", "--version").Run(); err != nil {
		t.Fatalf("Docker Compose not available: %v", err)
	}
}

// TestCrossLanguageRoundTrip is the live cross-language round-trip suite:
// it starts a single RabbitMQ container for every scenario below (S1-S6),
// since each scenario already gets its own fresh, uniquely-named queue
// topology (uniqueSource) and therefore never leaks dead-letter/retry state
// into another scenario — see uniqueSource's doc comment. Gated behind
// requireXRT; a plain `go test ./...` never reaches this far.
func TestCrossLanguageRoundTrip(t *testing.T) {
	requireXRT(t)
	requirePython3(t)

	startRabbitMQ(t)
	defer stopRabbitMQ(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	t.Run("S1_GoPublish_PythonConsume", func(t *testing.T) {
		testGoPublishPythonConsume(t, ctx)
	})
	t.Run("S2_PythonPublish_GoConsume", func(t *testing.T) {
		testPythonPublishGoConsume(t, ctx)
	})
	t.Run("S3_TieredRetry_DeadLetter", func(t *testing.T) {
		testTieredRetryDeadLetter(t, ctx)
	})
	t.Run("S4_UnregisteredMessageType_BoundedPoison", func(t *testing.T) {
		testUnregisteredMessageTypePoison(t, ctx)
	})
	t.Run("S5a_RPCSuccess_GoCallsPython", func(t *testing.T) {
		testRPCSuccessGoCallsPython(t, ctx)
	})
	t.Run("S5b_RPCSuccess_PythonCallsGo", func(t *testing.T) {
		testRPCSuccessPythonCallsGo(t, ctx)
	})
	t.Run("S6_RPCError_GoCallsPython", func(t *testing.T) {
		testRPCErrorGoCallsPython(t, ctx)
	})
}

// testGoPublishPythonConsume is S1: Go publishes a PingRequest, python
// consumes it via `consume-ping` (typed dispatch, Go -> Python wire).
//
// # The cycle-1 Go-publish-before-consumer-binds race, re-verified
//
// Cycle 1's race was: a Publish that reaches MainExchange before any
// consumer's own Consume call had declared/bound that destination's queue
// had nowhere durable to be routed to (a topic exchange silently drops a
// message published under a routing key nothing is yet bound to).
//
// The mechanism that ACTUALLY prevents this now is
// rabbitmq.Publisher.Publish's own cycle-2 publish-time auto-declare (see
// bus/rabbitmq/publisher.go's doc comment, "the publish-auto-declare race
// fix"): the FIRST time a *rabbitmq.Publisher publishes to a given
// destination, it declares that destination's full topology itself, before
// the publish, regardless of whether any consumer has ever touched that
// destination. This harness's own declareTopology call below is
// deliberately kept anyway as explicit belt-and-suspenders (matching this
// task's brief) and to make the topology's arguments explicit at the top of
// the test, but it is not what closes the race — Publisher.Publish's own
// auto-declare is what would still close it even if this harness's
// pre-declare call were deleted.
func testGoPublishPythonConsume(t *testing.T, ctx context.Context) {
	source := uniqueSource("xrt.s1.ping")
	text := "hello-from-go-" + source

	cfg := rabbitmq.Config{URL: rabbitmqURL, RetryTTLs: rabbitmq.DefaultRetryStageTTLs}
	conn := newHarnessConnection(t, ctx, cfg)
	declareTopology(t, ctx, conn, source, cfg.RetryTTLs)

	// Start Python's consumer before Go publishes: not required for
	// correctness (see doc comment above — the queue already durably
	// exists), but it avoids wasting any of consume-ping's own bounded
	// timeout budget waiting to bind.
	py := startPythonHelper(t, ctx, "consume-ping", source, "15")
	time.Sleep(pythonStartupGrace)

	pub := rabbitmq.NewPublisher(conn, cfg)
	if err := bus.Publish[*messagesv1.PingRequest](ctx, pub, source, &messagesv1.PingRequest{Message: text}); err != nil {
		t.Fatalf("go publish: %v", err)
	}

	if err := py.wait(t, 20*time.Second); err != nil {
		t.Fatalf("python consume-ping failed: %v\nstdout: %s", err, py.stdout.String())
	}

	var result consumePingResult
	if err := json.Unmarshal([]byte(lastNonEmptyLine(py.stdout.String())), &result); err != nil {
		t.Fatalf("parse python consume-ping stdout JSON: %v\nstdout: %s", err, py.stdout.String())
	}
	if result.ID == "" {
		t.Error("consume-ping result.id is empty")
	}
	if result.MessageType != pingRequestType {
		t.Errorf("consume-ping result.message_type = %q, want %q", result.MessageType, pingRequestType)
	}
	if result.Payload.Message != text {
		t.Errorf("consume-ping result.payload.message = %q, want %q", result.Payload.Message, text)
	}
}

// testPythonPublishGoConsume is S2: python `publish-ping` publishes,
// go consumes via a HandlerRegistry(PingRequest) (Python -> Go wire).
func testPythonPublishGoConsume(t *testing.T, ctx context.Context) {
	source := uniqueSource("xrt.s2.ping")
	text := "hello-from-python-" + source

	cfg := rabbitmq.Config{URL: rabbitmqURL, RetryTTLs: rabbitmq.DefaultRetryStageTTLs}
	conn := newHarnessConnection(t, ctx, cfg)
	declareTopology(t, ctx, conn, source, cfg.RetryTTLs)

	registry := bus.NewHandlerRegistry()
	received := make(chan string, 1)
	if err := bus.RegisterHandler(registry, func(_ context.Context, msg *messagesv1.PingRequest) error {
		select {
		case received <- msg.GetMessage():
		default:
		}
		return nil
	}); err != nil {
		t.Fatalf("register go handler: %v", err)
	}

	consumer := rabbitmq.NewConsumer(conn, cfg)
	consumeCtx, cancelConsume := context.WithCancel(ctx)
	defer cancelConsume()
	// bus/rabbitmq's Consume MaxRetries option SHOULD equal len(Config.RetryTTLs)
	// (see rabbitmq/consumer.go's own doc comment) -- kept in sync here even
	// though this scenario's happy path never actually retries.
	go func() {
		_ = consumer.Consume(consumeCtx, []string{source}, registry, bus.WithMaxRetries(len(cfg.RetryTTLs)))
	}()

	// Start Go's consumer before Python publishes -- mirrors S1's ordering
	// in the other direction, per this task's timing-coordination
	// constraint.
	time.Sleep(goConsumerStartupGrace)

	stdout, err := runPythonHelper(t, ctx, "publish-ping", source, text)
	if err != nil {
		t.Fatalf("python publish-ping failed: %v\nstdout: %s", err, stdout)
	}

	select {
	case got := <-received:
		if got != text {
			t.Errorf("go handler received payload.message = %q, want %q", got, text)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for the go handler to receive python's published message")
	}
}

// testTieredRetryDeadLetter is S3: publish, consumer fails N times, the
// message bounces through the tiered-retry stages via native TTL+DLX, then
// succeeds; separately, an always-fail case lands the message in the
// terminal parking queue once its retry budget is exhausted.
//
// # S3 TTL coordination, resolved
//
// See doc.go's "S3 tiered-retry TTL coordination" section for the full
// rationale: this test declares source's topology from the GO side FIRST,
// with the short, harness-local xrtRetryTTLs override, before ever starting
// the corresponding python_helper.py subprocess. python_helper.py's own
// Config for the same queue name must resolve to the IDENTICAL ordered TTL
// list, or its own topology declare/consume would hit a 406
// PRECONDITION_FAILED the moment it disagreed with what this harness
// already declared on the broker.
//
// This was flagged as a cross-agent coordination requirement rather than
// guessed at, and python_helper.py's own module doc comment confirms the
// concrete mechanism: it reads MSGBUS_XRT_RETRY_TTLS_MS (comma-separated
// milliseconds) and defaults its own max_retries to len(retry_ttls) when
// MSGBUS_XRT_MAX_RETRIES is unset. xrtRetryTTLsMSEnv() below sets that
// environment variable to xrtRetryTTLs's own millisecond encoding on every
// python_helper.py subprocess this test starts, so both sides resolve to
// the identical 2s/3s/4s tiered-retry topology.
func testTieredRetryDeadLetter(t *testing.T, ctx context.Context) {
	t.Run("EscalatesThenSucceeds", func(t *testing.T) {
		source := uniqueSource("xrt.s3.retry")
		text := "retry-me-" + source

		cfg := rabbitmq.Config{URL: rabbitmqURL, RetryTTLs: xrtRetryTTLs}
		conn := newHarnessConnection(t, ctx, cfg)
		declareTopology(t, ctx, conn, source, xrtRetryTTLs)

		py := startPythonHelperEnv(t, ctx, []string{xrtRetryTTLsMSEnv()}, "consume-ping", source, "30", "2")
		time.Sleep(pythonStartupGrace)

		pub := rabbitmq.NewPublisher(conn, cfg)
		if err := bus.Publish[*messagesv1.PingRequest](ctx, pub, source, &messagesv1.PingRequest{Message: text}); err != nil {
			t.Fatalf("go publish: %v", err)
		}

		if err := py.wait(t, 40*time.Second); err != nil {
			t.Fatalf("python consume-ping (fail_count=2) failed: %v\nstdout: %s", err, py.stdout.String())
		}

		var result consumePingResult
		if err := json.Unmarshal([]byte(lastNonEmptyLine(py.stdout.String())), &result); err != nil {
			t.Fatalf("parse python consume-ping stdout JSON: %v\nstdout: %s", err, py.stdout.String())
		}
		if result.Payload.Message != text {
			t.Errorf("consume-ping result.payload.message = %q, want %q", result.Payload.Message, text)
		}
		if result.RetryCount < 2 {
			t.Errorf("consume-ping result.retry_count = %d, want >= 2 (the message must have escalated through at least 2 tiered-retry stages -- see bus/doc.go section 4 -- before this final, successful delivery)", result.RetryCount)
		}
	})

	t.Run("MaxRetriesExceeded_ParksMessage", func(t *testing.T) {
		source := uniqueSource("xrt.s3.maxretries")
		text := "always-fails-" + source

		cfg := rabbitmq.Config{URL: rabbitmqURL, RetryTTLs: xrtRetryTTLs}
		conn := newHarnessConnection(t, ctx, cfg)
		declareTopology(t, ctx, conn, source, xrtRetryTTLs)

		// python_helper.py's fail_count=-1 ("always fail") mode exits 0 and
		// prints {"status": "always_failed", "handler_invocations": N} once
		// its own consume() call returns (its handler timing out waiting for
		// a success event that never fires) -- see alwaysFailedResult. This
		// sub-test's PRIMARY assertion is nonetheless the definitive,
		// wire-level outcome via peekParkedMessage (the message must land in
		// source's own parking queue with dead_letter.failure_reason ==
		// "max_retries_exceeded" after exhausting every configured retry
		// stage, exactly as bus/doc.go section 2 rule 4 requires, regardless
		// of which language's consumer enforced it); python's own JSON is
		// parsed as a secondary, corroborating check only.
		py := startPythonHelperEnv(t, ctx, []string{xrtRetryTTLsMSEnv()}, "consume-ping", source, "20", "-1")
		time.Sleep(pythonStartupGrace)

		pub := rabbitmq.NewPublisher(conn, cfg)
		if err := bus.Publish[*messagesv1.PingRequest](ctx, pub, source, &messagesv1.PingRequest{Message: text}); err != nil {
			t.Fatalf("go publish: %v", err)
		}

		msg, found := peekParkedMessage(t, ctx, conn, source, 25*time.Second)

		if perr := py.wait(t, 25*time.Second); perr != nil {
			t.Logf("python consume-ping (fail_count=-1) exited non-zero: %v (unexpected per python_helper.py's own contract, but not this sub-test's primary pass/fail signal -- see doc comment)", perr)
		} else if line := lastNonEmptyLine(py.stdout.String()); line != "" {
			var alwaysFailed alwaysFailedResult
			if err := json.Unmarshal([]byte(line), &alwaysFailed); err != nil {
				t.Logf("could not parse python consume-ping (fail_count=-1) stdout as JSON (non-fatal, secondary check only): %v\nstdout: %s", err, line)
			} else {
				if alwaysFailed.Status != "always_failed" {
					t.Errorf("consume-ping (fail_count=-1) result.status = %q, want %q", alwaysFailed.Status, "always_failed")
				}
				if alwaysFailed.HandlerInvocations < 1 {
					t.Errorf("consume-ping (fail_count=-1) result.handler_invocations = %d, want >= 1", alwaysFailed.HandlerInvocations)
				}
			}
		}

		if !found {
			t.Fatalf("no message ever landed in parking queue %q: max_retries_exceeded terminal parking did not occur", rabbitmq.ParkingQueueName(source))
		}
		if msg.DeadLetter == nil {
			t.Fatal("parked message has no DeadLetter metadata at all")
		}
		if msg.DeadLetter.FailureReason != "max_retries_exceeded" {
			t.Errorf("parked message dead_letter.failure_reason = %q, want %q", msg.DeadLetter.FailureReason, "max_retries_exceeded")
		}
		if msg.DeadLetter.RetryCount < len(xrtRetryTTLs) {
			t.Errorf("parked message dead_letter.retry_count = %d, want >= %d (number of configured retry stages)", msg.DeadLetter.RetryCount, len(xrtRetryTTLs))
		}
	})
}

// testUnregisteredMessageTypePoison is S4: a message whose type has no
// registered handler must be bounded terminal poison -- exactly one
// delivery, landing directly in the parking queue -- never an unbounded
// requeue loop. Covers the Go-publishes/Python-consumes direction (the
// brief requires at least one).
func testUnregisteredMessageTypePoison(t *testing.T, ctx context.Context) {
	source := uniqueSource("xrt.s4.unregistered")

	cfg := rabbitmq.Config{URL: rabbitmqURL, RetryTTLs: rabbitmq.DefaultRetryStageTTLs}
	conn := newHarnessConnection(t, ctx, cfg)
	declareTopology(t, ctx, conn, source, cfg.RetryTTLs)

	py := startPythonHelper(t, ctx, "consume-unregistered", source, "15")
	time.Sleep(pythonStartupGrace)

	pub := rabbitmq.NewPublisher(conn, cfg)
	// python's consume-unregistered process's own HandlerRegistry has no
	// handler registered for whatever type arrives here, so
	// bus/doc.go section 2 rule 3 (unregistered_message_type) rejects it
	// straight to the parking queue on its very FIRST delivery, before ever
	// reaching a Handler -- see bus/consumer.go's HandlerRegistry.Lookup
	// contract. That is what "bounded" means: exactly one delivery, never an
	// unbounded redelivery loop, regardless of retry budget.
	if err := bus.Publish[*messagesv1.PingRequest](ctx, pub, source, &messagesv1.PingRequest{Message: "poison"}); err != nil {
		t.Fatalf("go publish: %v", err)
	}

	if err := py.wait(t, 20*time.Second); err != nil {
		t.Fatalf("python consume-unregistered failed: %v\nstdout: %s", err, py.stdout.String())
	}

	var result consumeUnregisteredResult
	if err := json.Unmarshal([]byte(lastNonEmptyLine(py.stdout.String())), &result); err != nil {
		t.Fatalf("parse python consume-unregistered stdout JSON: %v\nstdout: %s", err, py.stdout.String())
	}
	if result.Status != "poisoned" {
		t.Errorf("consume-unregistered result.status = %q, want %q (deliveries=%d)", result.Status, "poisoned", result.Deliveries)
	}
	if result.Deliveries != 1 {
		t.Errorf("consume-unregistered result.deliveries = %d, want exactly 1 (unregistered_message_type is a bus-assigned terminal rejection on the FIRST delivery, never redelivered -- bus/doc.go section 2 rule 3)", result.Deliveries)
	}
}

// testRPCSuccessGoCallsPython is S5(a): go bus.Call[PingRequest,PongResponse]
// against python's `rpc-serve-ping` RPC responder.
func testRPCSuccessGoCallsPython(t *testing.T, ctx context.Context) {
	destination := uniqueSource("xrt.s5a.rpc")
	text := "ping-go-calls-python-" + destination

	cfg := rabbitmq.Config{URL: rabbitmqURL, RetryTTLs: rabbitmq.DefaultRetryStageTTLs}
	conn := newHarnessConnection(t, ctx, cfg)
	declareTopology(t, ctx, conn, destination, cfg.RetryTTLs)

	py := startPythonHelper(t, ctx, "rpc-serve-ping", destination, "15")
	time.Sleep(pythonStartupGrace)

	pub := rabbitmq.NewPublisher(conn, cfg)
	callCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	resp, err := bus.Call[*messagesv1.PingRequest, *messagesv1.PongResponse](callCtx, pub, destination, &messagesv1.PingRequest{Message: text})
	if err != nil {
		t.Fatalf("go Call against python rpc-serve-ping: %v", err)
	}
	if resp.GetMessage() != text {
		t.Errorf("PongResponse.message = %q, want %q", resp.GetMessage(), text)
	}
	if resp.GetReceivedAt() == nil {
		t.Error("PongResponse.received_at is unset")
	}

	if err := py.wait(t, 10*time.Second); err != nil {
		t.Fatalf("python rpc-serve-ping did not exit cleanly after serving one request: %v", err)
	}
}

// testRPCSuccessPythonCallsGo is S5(b): python's `rpc-call-ping` calls
// against a go RegisterRPCHandler(PingRequest -> PongResponse) responder.
func testRPCSuccessPythonCallsGo(t *testing.T, ctx context.Context) {
	destination := uniqueSource("xrt.s5b.rpc")
	text := "ping-python-calls-go-" + destination

	cfg := rabbitmq.Config{URL: rabbitmqURL, RetryTTLs: rabbitmq.DefaultRetryStageTTLs}
	conn := newHarnessConnection(t, ctx, cfg)
	declareTopology(t, ctx, conn, destination, cfg.RetryTTLs)

	pub := rabbitmq.NewPublisher(conn, cfg) // also this responder's bus.ReplyPublisher.

	registry := bus.NewHandlerRegistry()
	if err := bus.RegisterRPCHandler(registry, func(_ context.Context, req *messagesv1.PingRequest) (*messagesv1.PongResponse, error) {
		return &messagesv1.PongResponse{Message: req.GetMessage(), ReceivedAt: timestamppb.Now()}, nil
	}, pub); err != nil {
		t.Fatalf("register go rpc handler: %v", err)
	}

	consumer := rabbitmq.NewConsumer(conn, cfg)
	consumeCtx, cancelConsume := context.WithCancel(ctx)
	defer cancelConsume()
	go func() {
		_ = consumer.Consume(consumeCtx, []string{destination}, registry, bus.WithMaxRetries(len(cfg.RetryTTLs)))
	}()

	// Start the go responder before python's caller, mirroring every other
	// scenario's "start the passive side first" ordering.
	time.Sleep(goConsumerStartupGrace)

	stdout, err := runPythonHelper(t, ctx, "rpc-call-ping", destination, text, "15")
	if err != nil {
		t.Fatalf("python rpc-call-ping failed: %v\nstdout: %s", err, stdout)
	}

	var pong struct {
		Message    string `json:"message"`
		ReceivedAt any    `json:"received_at"`
	}
	if err := json.Unmarshal([]byte(lastNonEmptyLine(stdout)), &pong); err != nil {
		t.Fatalf("parse python rpc-call-ping stdout JSON: %v\nstdout: %s", err, stdout)
	}
	if pong.Message != text {
		t.Errorf("PongResponse.message = %q, want %q", pong.Message, text)
	}
	if pong.ReceivedAt == nil {
		t.Error("PongResponse.received_at is unset/null in python's rpc-call-ping output")
	}
}

// testRPCErrorGoCallsPython is S6: go bus.Call against python's
// `rpc-serve-error` RPC responder, whose handler always errors -- the
// framework must auto-translate that into an ErrorResponse reply, and the
// go caller must recover it via bus.AsRPCError.
func testRPCErrorGoCallsPython(t *testing.T, ctx context.Context) {
	destination := uniqueSource("xrt.s6.rpcerror")
	text := "trigger-error-" + destination

	cfg := rabbitmq.Config{URL: rabbitmqURL, RetryTTLs: rabbitmq.DefaultRetryStageTTLs}
	conn := newHarnessConnection(t, ctx, cfg)
	declareTopology(t, ctx, conn, destination, cfg.RetryTTLs)

	py := startPythonHelper(t, ctx, "rpc-serve-error", destination, "15")
	time.Sleep(pythonStartupGrace)

	pub := rabbitmq.NewPublisher(conn, cfg)
	callCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	_, err := bus.Call[*messagesv1.PingRequest, *messagesv1.PongResponse](callCtx, pub, destination, &messagesv1.PingRequest{Message: text})
	if err == nil {
		t.Fatal("expected bus.Call to fail against python's rpc-serve-error handler, got success")
	}

	errResp, ok := bus.AsRPCError(err)
	if !ok {
		t.Fatalf("bus.Call error is not a *bus.RPCError (AsRPCError returned ok=false): %v", err)
	}
	if errResp.GetMessage() == "" {
		t.Error("ErrorResponse.message is empty")
	}
	t.Logf("received ErrorResponse from python rpc-serve-error: code=%q message=%q", errResp.GetCode(), errResp.GetMessage())

	if err := py.wait(t, 10*time.Second); err != nil {
		t.Fatalf("python rpc-serve-error did not exit cleanly after serving one (erroring) request: %v", err)
	}
}
