package harness

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/JinishBhardwaj/message-bus-golang/bus/rabbitmq"
)

// rabbitmqURL is the fixed broker address docker-compose.yml (this
// directory) publishes RabbitMQ's AMQP port on.
const rabbitmqURL = "amqp://guest:guest@localhost:5672/"

// requireXRT skips t unless the opt-in MSGBUS_X_RT=1 environment variable is
// set. This is the ONE gate every test in this package that touches a real
// broker or shells out to python_helper.py MUST call first, so that a plain
// `go test ./...` in this module never requires Docker or a live broker.
func requireXRT(t *testing.T) {
	t.Helper()
	if os.Getenv("MSGBUS_X_RT") != "1" {
		t.Skip("skipping cross-language round-trip test: set MSGBUS_X_RT=1 to opt in (requires Docker, a working RabbitMQ image pull, and python3 with python_helper.py's dependencies installed)")
	}
}

// requirePython3 fails t immediately (not skips — MSGBUS_X_RT=1 already
// signals the caller intends to run this suite for real) if no `python3`
// binary is on PATH.
func requirePython3(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("python3"); err != nil {
		t.Fatalf("python3 not found on PATH, required for the cross-language round-trip suite: %v", err)
	}
}

// harnessDir returns this directory (test-harness/) regardless of the
// caller's working directory, so docker-compose and python_helper.py can
// always be located and invoked with the right relative paths.
func harnessDir(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("failed to get working directory: %v", err)
	}
	if !strings.HasSuffix(wd, "test-harness") {
		wd = filepath.Join(filepath.Dir(wd), "test-harness")
	}
	return wd
}

// startRabbitMQ starts a RabbitMQ container via docker-compose and blocks
// until this harness can successfully open (and immediately close) a
// connection to it, or fails t after 30s.
func startRabbitMQ(t *testing.T) {
	t.Helper()
	wd := harnessDir(t)

	cmd := exec.Command("docker", "compose", "-f", "docker-compose.yml", "up", "-d")
	cmd.Dir = wd
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Logf("docker-compose up output: %s", output)
		t.Fatalf("failed to start RabbitMQ: %v", err)
	}
	t.Logf("RabbitMQ started: %s", output)

	deadline := time.Now().Add(30 * time.Second)
	for {
		if time.Now().After(deadline) {
			t.Fatal("timeout waiting for RabbitMQ to be ready")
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

// stopRabbitMQ stops the RabbitMQ container docker-compose started. Errors
// are logged, not fataled, so cleanup never masks the actual test failure it
// runs after (via t.Cleanup/defer).
func stopRabbitMQ(t *testing.T) {
	t.Helper()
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
