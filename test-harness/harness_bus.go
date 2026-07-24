package harness

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/JinishBhardwaj/message-bus-golang/bus"
	"github.com/JinishBhardwaj/message-bus-golang/bus/rabbitmq"
)

// pythonStartupGrace is a fixed, generous grace period this harness sleeps
// after starting a python_helper.py subprocess that must be actively
// consuming/serving BEFORE this harness's Go side publishes/calls against
// it — Python interpreter start + pika/aio-pika connection establishment is
// slower than this harness's own in-process Go goroutine startup
// (goConsumerStartupGrace). This is a best-effort ordering aid only, never
// the mechanism that actually prevents message loss: see
// testGoPublishPythonConsume's doc comment (roundtrip_test.go) for what
// does.
const pythonStartupGrace = 2 * time.Second

// goConsumerStartupGrace is the equivalent grace period for a Go-side
// rabbitmq.Consumer.Consume goroutine this harness starts before invoking a
// python_helper.py subprocess that publishes or calls against it.
const goConsumerStartupGrace = 500 * time.Millisecond

// uniqueSource returns a fresh, never-before-used source/destination name
// under prefix, so every (sub)test declares and touches its own queue
// topology — this is this harness's cleanup mechanism (per this task's
// "ensure ... queue cleanup between scenarios so retry_count/state doesn't
// leak across tests" requirement): rather than deleting queues between
// scenarios, every scenario simply gets brand-new ones that have no prior
// dead-letter/retry history to leak.
func uniqueSource(prefix string) string {
	id := bus.NewMessageID()
	return prefix + "." + strings.SplitN(id, "-", 2)[0]
}

// newHarnessConnection returns a *rabbitmq.Connection already Connected
// against rabbitmqURL under cfg, registering t.Cleanup to Close it. Fails t
// immediately on a connect error (this harness always expects a live broker
// to already be up via startRabbitMQ by the time this is called).
func newHarnessConnection(t *testing.T, ctx context.Context, cfg rabbitmq.Config) *rabbitmq.Connection {
	t.Helper()
	conn := rabbitmq.NewConnection(cfg)
	if err := conn.Connect(ctx); err != nil {
		t.Fatalf("connect to rabbitmq: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

// declareTopology declares source's full tiered-retry topology (main +
// len(retryTTLs) retry-stage + parking queues) on a fresh channel from conn,
// using retryTTLs verbatim (the caller MUST pass the exact same ordered
// list it configures onto any rabbitmq.Config it also constructs for
// source, or this adapter's own idempotent-declare invariant is violated by
// this harness itself — see rabbitmq.Config.RetryTTLs's doc comment).
//
// Exported as its own step (rather than relying solely on Publisher.Publish
// or Consumer.Consume's own auto-declare) purely as explicit
// belt-and-suspenders and, for S3 specifically, to guarantee THIS harness's
// Go side is the one that fixes the queue arguments on the broker before
// python_helper.py ever touches the same queue name — see
// testTieredRetryDeadLetter's doc comment in roundtrip_test.go.
func declareTopology(t *testing.T, ctx context.Context, conn *rabbitmq.Connection, source string, retryTTLs []time.Duration) {
	t.Helper()
	ch, err := conn.Channel(ctx)
	if err != nil {
		t.Fatalf("open channel to declare topology for %q: %v", source, err)
	}
	defer ch.Close()

	if err := rabbitmq.DeclareSourceTopology(ch, source, retryTTLs); err != nil {
		t.Fatalf("declare source topology for %q: %v", source, err)
	}
}

// peekParkedMessage polls source's parking queue (rabbitmq.ParkingQueueName)
// via a plain, manual basic.get — deliberately NOT via Consumer.Consume,
// since this harness's own Go Consumer never subscribes to a parking queue
// any more than the production adapter does — until a message is available
// or timeout elapses, decodes it as a bus.Message, acks it, and returns it.
// Used by S3's max-retries sub-scenario to verify the definitive, wire-level
// outcome of terminal parking directly, independent of python_helper.py's
// own process exit/stdout contract for its fail_count=-1 mode (which this
// harness's CLI contract does not fully pin down — see that test's doc
// comment).
func peekParkedMessage(t *testing.T, ctx context.Context, conn *rabbitmq.Connection, source string, timeout time.Duration) (bus.Message, bool) {
	t.Helper()

	ch, err := conn.Channel(ctx)
	if err != nil {
		t.Fatalf("open channel to peek parking queue for %q: %v", source, err)
	}
	defer ch.Close()

	parkingQueue := rabbitmq.ParkingQueueName(source)
	deadline := time.Now().Add(timeout)
	for {
		d, ok, err := ch.Get(parkingQueue, false)
		if err != nil {
			t.Fatalf("basic.get parking queue %q: %v", parkingQueue, err)
		}
		if ok {
			msg, decodeErr := bus.DecodeMessage(d.Body)
			if decodeErr != nil {
				t.Fatalf("decode parked message from %q: %v", parkingQueue, decodeErr)
			}
			_ = d.Ack(false)
			return msg, true
		}
		if time.Now().After(deadline) {
			return bus.Message{}, false
		}
		time.Sleep(300 * time.Millisecond)
	}
}
