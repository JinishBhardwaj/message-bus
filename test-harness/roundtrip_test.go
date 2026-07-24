package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/JinishBhardwaj/message-bus-golang/bus"
	"github.com/JinishBhardwaj/message-bus-golang/bus/rabbitmq"
)

// --------------------------------------------------------------------------
// GO-RABBIT-REBUILD (cycle 2) note
// --------------------------------------------------------------------------
//
// This file was written against the cycle-1 wire/topology (single-source
// Consumer.Consume, JSON envelope, bus.Envelope/DecodeEnvelope,
// Config.RetryTTL). bus/ core and bus/rabbitmq have since moved to the
// cycle-2 protobuf envelope, the multi-source registry-driven Consume seam,
// and the tiered-retry topology (see bus/rabbitmq/doc.go). The Python side
// of this harness (python_helper.py) has NOT yet been rebuilt for cycle 2
// either (it still calls messagebus.rabbitmq.factory.create_connection,
// Config.retry_ttl, single-source Consumer.consume(queue, handler), etc.) —
// that is PY-RABBIT/messagebus-test-engineer's responsibility, not this
// task's (GO-RABBIT-REBUILD's brief is explicit: "no live broker; X-RT
// deferred" to the combined GO/PY-RABBIT cross-parity gate).
//
// This file is therefore updated ONLY enough to compile cleanly against the
// current bus/bus.rabbitmq APIs (restoring `go build ./...` / `go vet ./...`
// / `go test ./...` across the module, per this task's verification
// requirements) and to skip actual execution by default: a genuine,
// semantically-updated cross-language round-trip suite against the
// tiered-retry topology is deferred to that combined gate, once
// python_helper.py has also been rebuilt against message-bus-python's
// cycle-2 RabbitMQConsumer/RabbitMQPublisher/Config shapes.
//
// Set MSGBUS_X_RT=1 to opt into actually running these tests (requires
// Docker, a working RabbitMQ image pull, and a cycle-2-compatible
// python_helper.py) — this is deliberately NOT the default, so a normal
// `go test ./...` run never requires a live broker.

const (
	rabbitmqURL = "amqp://guest:guest@localhost:5672/"
	testSource  = "test.roundtrip"
	testTimeout = 30 * time.Second
)

// requireXRT skips t unless the opt-in MSGBUS_X_RT=1 environment variable
// is set — see this file's module-level doc comment above.
func requireXRT(t *testing.T) {
	t.Helper()
	if os.Getenv("MSGBUS_X_RT") != "1" {
		t.Skip("skipping cross-language round-trip test: set MSGBUS_X_RT=1 to opt in (requires Docker and a cycle-2-compatible python_helper.py); see this file's doc comment")
	}
}

// TestDockerComposeSetup ensures Docker and docker-compose are available.
func TestDockerComposeSetup(t *testing.T) {
	requireXRT(t)

	cmd := exec.Command("docker", "--version")
	if err := cmd.Run(); err != nil {
		t.Fatalf("Docker not available: %v", err)
	}
	cmd = exec.Command("docker", "compose", "--version")
	if err := cmd.Run(); err != nil {
		t.Fatalf("Docker Compose not available: %v", err)
	}
}

// harnessDir returns the test-harness directory regardless of the caller's
// working directory.
func harnessDir(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("Failed to get working directory: %v", err)
	}
	if !strings.HasSuffix(wd, "test-harness") {
		wd = filepath.Join(filepath.Dir(wd), "test-harness")
	}
	return wd
}

// startRabbitMQ starts a RabbitMQ container via docker-compose.
func startRabbitMQ(t *testing.T) {
	wd := harnessDir(t)

	cmd := exec.Command("docker", "compose", "-f", "docker-compose.yml", "up", "-d")
	cmd.Dir = wd
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Logf("docker-compose up output: %s", output)
		t.Fatalf("Failed to start RabbitMQ: %v", err)
	}
	t.Logf("RabbitMQ started: %s", output)

	deadline := time.Now().Add(30 * time.Second)
	for {
		if time.Now().After(deadline) {
			t.Fatal("Timeout waiting for RabbitMQ to be ready")
		}

		conn := rabbitmq.NewConnection(rabbitmq.Config{URL: rabbitmqURL})
		if err := conn.Connect(context.Background()); err == nil {
			_ = conn.Close(context.Background())
			t.Log("RabbitMQ is ready")
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// stopRabbitMQ stops the RabbitMQ container.
func stopRabbitMQ(t *testing.T) {
	wd := harnessDir(t)

	cmd := exec.Command("docker", "compose", "-f", "docker-compose.yml", "down")
	cmd.Dir = wd
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Logf("docker-compose down failed: %v", err)
		t.Logf("output: %s", output)
	} else {
		t.Logf("RabbitMQ stopped: %s", output)
	}
}

// declareGoTopology declares the full tiered-retry queue topology for a
// source in Go.
func declareGoTopology(t *testing.T, ctx context.Context, cfg rabbitmq.Config, conn *rabbitmq.Connection, source string) {
	t.Helper()

	retryTTLs := cfg.RetryTTLs
	if len(retryTTLs) == 0 {
		retryTTLs = rabbitmq.DefaultRetryStageTTLs
	}

	ch, err := conn.Channel(ctx)
	if err != nil {
		t.Fatalf("Failed to get channel: %v", err)
	}
	defer ch.Close()

	if err := rabbitmq.DeclareSourceTopology(ch, source, retryTTLs); err != nil {
		t.Fatalf("Failed to declare source topology: %v", err)
	}
	t.Logf("[GO] Topology declared for source: %s", source)
}

// TestRoundTrip_GoPublishPythonConsume, TestRoundTrip_PythonPublishGoConsume,
// TestDeadLetter_PythonFailureGoConsumes, and TestMaxRetries_ExceededGoConsumes
// (cycle 1) exercised the full cross-language round trip against the
// python_helper.py CLI. As documented at the top of this file, that helper
// has not yet been rebuilt against message-bus-python's cycle-2 API, so
// these are deferred to the combined GO/PY-RABBIT cross-parity gate rather
// than reimplemented here against a still-cycle-1 counterpart. A single
// placeholder test is kept, gated the same way as every other test in this
// file, to preserve the harness's Docker-availability check and topology-
// declare smoke test until that gate lands.
func TestRoundTrip_GoDeclareTopology_Smoke(t *testing.T) {
	requireXRT(t)
	startRabbitMQ(t)
	defer stopRabbitMQ(t)

	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()

	cfg := rabbitmq.Config{URL: rabbitmqURL}
	conn := rabbitmq.NewConnection(cfg)
	if err := conn.Connect(ctx); err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close(context.Background())

	declareGoTopology(t, ctx, cfg, conn, testSource)

	payload, err := anypb.New(&emptypb.Empty{})
	if err != nil {
		t.Fatalf("Failed to build placeholder payload: %v", err)
	}

	pub := rabbitmq.NewPublisher(conn, cfg)
	msg := bus.Message{
		ID:          bus.NewMessageID(),
		MessageType: string(payload.MessageName()),
		Payload:     payload,
		CreatedAt:   time.Now().UTC(),
	}
	if err := pub.Publish(ctx, testSource, msg); err != nil {
		t.Fatalf("Failed to publish: %v", err)
	}
}
