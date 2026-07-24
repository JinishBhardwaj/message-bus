package harness

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// pythonHelperScript is python_helper.py's file name, relative to
// harnessDir(t) — see runPythonHelper/startPythonHelper, both of which set
// cmd.Dir to harnessDir(t) so this relative name always resolves correctly
// regardless of the test binary's own working directory.
const pythonHelperScript = "python_helper.py"

// pythonXRTURLEnv sets python_helper.py's own MSGBUS_XRT_URL override (see
// that script's module doc comment, "Retry-stage TTL overrides (env
// vars)") to rabbitmqURL explicitly, on every invocation this harness makes
// — belt-and-suspenders against this constant and python_helper.py's own
// hardcoded default (which happen to agree today) ever silently diverging.
func pythonXRTURLEnv() string {
	return "MSGBUS_XRT_URL=" + rabbitmqURL
}

// pythonEnv builds the full environment for a python_helper.py subprocess:
// this process's own environment, plus pythonXRTURLEnv, plus any
// scenario-specific overrides in extra (e.g. S3's MSGBUS_XRT_RETRY_TTLS_MS
// — see xrtRetryTTLsMSEnv in roundtrip_test.go). Later entries win on
// conflict, matching os/exec's own documented Env semantics, so extra can
// freely override pythonXRTURLEnv's value too if a future scenario ever
// needs to.
func pythonEnv(extra ...string) []string {
	env := append(os.Environ(), pythonXRTURLEnv())
	return append(env, extra...)
}

// pythonRun is a started (Cmd.Start, not yet necessarily finished)
// python_helper.py subprocess: stdout/stderr are captured into separate
// buffers (per this harness's CLI contract: stdout is JSON, stderr is
// free-form logging never parsed by this harness), and done resolves with
// cmd.Wait()'s return once the process exits. Used for every scenario where
// python_helper.py must be listening/serving BEFORE this harness's Go side
// publishes or calls against it (a consumer, or an RPC responder) — see
// startPythonHelper/startPythonHelperEnv.
type pythonRun struct {
	cmd    *exec.Cmd
	stdout *bytes.Buffer
	stderr *bytes.Buffer
	done   chan error
}

// startPythonHelper starts `python3 python_helper.py <args...>` in
// harnessDir(t) with no scenario-specific environment overrides beyond
// pythonXRTURLEnv — see startPythonHelperEnv for the general form, and S3's
// use of it (roundtrip_test.go) for the one scenario that needs an
// additional override (MSGBUS_XRT_RETRY_TTLS_MS).
func startPythonHelper(t *testing.T, ctx context.Context, args ...string) *pythonRun {
	t.Helper()
	return startPythonHelperEnv(t, ctx, nil, args...)
}

// startPythonHelperEnv is startPythonHelper, additionally setting every
// KEY=VALUE pair in extraEnv on top of pythonEnv's own baseline (see
// pythonEnv). Returns immediately (Cmd.Start, not Cmd.Run) — the caller is
// expected to give the subprocess a short head start (pythonStartupGrace)
// before publishing/calling against it, then use wait to block for its
// eventual exit. Fails t immediately if the process cannot even be started
// (e.g. python3 missing — see requirePython3, which every scenario calls
// first).
func startPythonHelperEnv(t *testing.T, ctx context.Context, extraEnv []string, args ...string) *pythonRun {
	t.Helper()

	cmd := exec.CommandContext(ctx, "python3", append([]string{pythonHelperScript}, args...)...)
	cmd.Dir = harnessDir(t)
	cmd.Env = pythonEnv(extraEnv...)

	pr := &pythonRun{
		cmd:    cmd,
		stdout: &bytes.Buffer{},
		stderr: &bytes.Buffer{},
		done:   make(chan error, 1),
	}
	cmd.Stdout = pr.stdout
	cmd.Stderr = pr.stderr

	if err := cmd.Start(); err != nil {
		t.Fatalf("start python3 %s %v: %v", pythonHelperScript, args, err)
	}
	go func() { pr.done <- cmd.Wait() }()

	t.Logf("[python] started: python3 %s %v (pid=%d, extra env=%v)", pythonHelperScript, args, cmd.Process.Pid, extraEnv)
	return pr
}

// wait blocks until pr's process exits or timeout elapses (killing the
// process and fataling t in the latter case — a python_helper.py subprocess
// that never exits within a generous, bounded timeout is itself a test
// failure, never something this harness should hang on indefinitely).
// Always logs pr's captured stderr before returning, since that is where
// python_helper.py's own free-form logging goes per this harness's CLI
// contract.
func (pr *pythonRun) wait(t *testing.T, timeout time.Duration) error {
	t.Helper()

	select {
	case err := <-pr.done:
		if pr.stderr.Len() > 0 {
			t.Logf("[python stderr]\n%s", pr.stderr.String())
		}
		return err
	case <-time.After(timeout):
		if pr.cmd.Process != nil {
			_ = pr.cmd.Process.Kill()
		}
		if pr.stderr.Len() > 0 {
			t.Logf("[python stderr]\n%s", pr.stderr.String())
		}
		t.Fatalf("python3 %s did not exit within %s", pythonHelperScript, timeout)
		return nil
	}
}

// runPythonHelper runs `python3 python_helper.py <args...>` to completion
// (Cmd.Run, blocking) in harnessDir(t) with pythonEnv's baseline
// environment, logs its captured stderr, and returns its captured stdout
// (trimmed) plus whatever error Cmd.Run itself returned (nil means exit
// code 0). Used for scenarios where python_helper.py is the ACTIVE side (a
// publisher, or an RPC caller) that this harness's Go side has already set
// up a passive listener/responder for beforehand.
func runPythonHelper(t *testing.T, ctx context.Context, args ...string) (stdout string, err error) {
	t.Helper()

	cmd := exec.CommandContext(ctx, "python3", append([]string{pythonHelperScript}, args...)...)
	cmd.Dir = harnessDir(t)
	cmd.Env = pythonEnv()

	var stdoutBuf, stderrBuf bytes.Buffer
	cmd.Stdout = &stdoutBuf
	cmd.Stderr = &stderrBuf

	err = cmd.Run()
	if stderrBuf.Len() > 0 {
		t.Logf("[python stderr] python3 %s %v:\n%s", pythonHelperScript, args, stderrBuf.String())
	}
	return strings.TrimSpace(stdoutBuf.String()), err
}

// lastNonEmptyLine returns the last non-blank line of s (trimmed), or "" if
// s has none. Defensive against a trailing newline or stray blank line
// around the single JSON object python_helper.py's CLI contract documents
// each JSON-producing subcommand as printing to stdout.
func lastNonEmptyLine(s string) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		if line := strings.TrimSpace(lines[i]); line != "" {
			return line
		}
	}
	return ""
}
