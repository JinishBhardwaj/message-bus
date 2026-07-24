package rabbitmq

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestDialWithContextRespectsCancellation verifies that dialWithContext
// returns promptly with ctx.Err() when ctx is cancelled before the dial
// completes, rather than blocking on amqp091-go's Dial (which has no
// native context support) — this is the mechanism Connection.Connect and
// the reconnect watcher both rely on to stay ctx-aware. It deliberately
// points at a non-routable address so the underlying dial cannot possibly
// succeed quickly, and does not require a live broker.
func TestDialWithContextRespectsCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := dialWithContext(ctx, "amqp://guest:guest@10.255.255.1:5672/")
	elapsed := time.Since(start)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("dialWithContext() error = %v, want context.DeadlineExceeded", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("dialWithContext() took %v to respect ctx cancellation, want well under the dial's own timeout", elapsed)
	}
}

// TestConnectionChannelWithoutConnect verifies that a *Connection which has
// never had Connect called on it reports ErrNotConnected rather than
// panicking or blocking, so Publisher/Consumer callers get a clear,
// documented error to retry against.
func TestConnectionChannelWithoutConnect(t *testing.T) {
	conn := NewConnection(Config{URL: "amqp://unused"})
	_, err := conn.Channel(context.Background())
	if !errors.Is(err, ErrNotConnected) {
		t.Fatalf("Channel() error = %v, want ErrNotConnected", err)
	}
}

// TestConnectionCloseIsIdempotent verifies Close never errors, including
// when called multiple times or before Connect ever succeeded, per the
// bus.Connection contract (bus/connection.go).
func TestConnectionCloseIsIdempotent(t *testing.T) {
	conn := NewConnection(Config{URL: "amqp://unused"})
	ctx := context.Background()

	if err := conn.Close(ctx); err != nil {
		t.Fatalf("Close() on never-connected Connection = %v, want nil", err)
	}
	if err := conn.Close(ctx); err != nil {
		t.Fatalf("second Close() = %v, want nil", err)
	}
}

// TestConnectionChannelAfterCloseIsErrClosed verifies Channel reports the
// permanent ErrClosed (not the retryable ErrNotConnected) once Close has
// been called, so callers like Consumer.Consume know not to keep retrying.
func TestConnectionChannelAfterCloseIsErrClosed(t *testing.T) {
	conn := NewConnection(Config{URL: "amqp://unused"})
	if err := conn.Close(context.Background()); err != nil {
		t.Fatalf("Close() = %v, want nil", err)
	}
	_, err := conn.Channel(context.Background())
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("Channel() after Close = %v, want ErrClosed", err)
	}
}

// TestWaitForChannelStopsRetryingOnceClosed verifies WaitForChannel does
// not retry forever against a permanently Closed Connection — it must
// return ErrClosed promptly rather than looping until ctx expires.
func TestWaitForChannelStopsRetryingOnceClosed(t *testing.T) {
	conn := NewConnection(Config{URL: "amqp://unused", ReconnectDelay: time.Hour})
	if err := conn.Close(context.Background()); err != nil {
		t.Fatalf("Close() = %v, want nil", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	_, err := conn.WaitForChannel(ctx)
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("WaitForChannel() error = %v, want ErrClosed (should not wait out the 1h ReconnectDelay)", err)
	}
}

// TestWaitForChannelRespectsContextWhenNeverConnected verifies
// WaitForChannel against a Connection that was never Connected (and so
// keeps reporting the retryable ErrNotConnected) gives up once ctx is
// done, rather than blocking forever.
func TestWaitForChannelRespectsContextWhenNeverConnected(t *testing.T) {
	conn := NewConnection(Config{URL: "amqp://unused", ReconnectDelay: 10 * time.Millisecond})

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()

	_, err := conn.WaitForChannel(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitForChannel() error = %v, want context.DeadlineExceeded", err)
	}
}
