package rabbitmq

import (
	"context"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/JinishBhardwaj/message-bus-golang/bus"
)

// Connection implements bus.Connection on top of a single amqp091-go
// *amqp.Connection, and is the ONLY type in this adapter responsible for
// dialing, closing, and transparently recovering that connection (SRP).
// Publisher and Consumer (publisher.go, consumer.go) never dial or close a
// connection themselves; they only ever ask a *Connection for a fresh
// channel via Channel, and are written to tolerate ErrNotConnected as a
// transient condition to retry against, never as a fatal error.
//
// Reconnect-on-drop (bus/connection.go's Connection contract) is
// implemented entirely inside this type: once Connect succeeds, a
// background goroutine watches the connection's own NotifyClose signal and,
// for any drop that was not caused by a deliberate Close, redials with a
// fixed backoff (Config.ReconnectDelay) until it succeeds, re-declaring the
// two fixed exchanges (MainExchange, DLXExchange — see topology.go) on the
// new connection before publishing it for Channel to hand out. Callers of
// Channel never see a raw *amqp.Connection or *amqp.Channel outside this
// package.
type Connection struct {
	cfg Config

	mu     sync.Mutex
	conn   *amqp.Connection
	closed bool
	stopCh chan struct{}

	replyMu sync.Mutex
	reply   *ReplyTransport
}

var _ bus.Connection = (*Connection)(nil)

// NewConnection returns a *Connection configured by cfg. Connect must be
// called before Channel (and therefore before Publish/Consume) will
// succeed.
func NewConnection(cfg Config) *Connection {
	return &Connection{cfg: cfg.withDefaults()}
}

// Connect implements bus.Connection. It dials the broker once, declares
// the two fixed exchanges (idempotent — safe on every call, including after
// an automatic reconnect), and starts the background reconnect watcher.
// Calling Connect again while already connected is a no-op that returns
// nil, per the bus.Connection contract.
func (c *Connection) Connect(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn != nil && !c.conn.IsClosed() {
		return nil
	}

	conn, err := dialWithContext(ctx, c.cfg.URL)
	if err != nil {
		return err
	}
	if err := declareFixedTopology(conn); err != nil {
		_ = conn.Close()
		return err
	}

	c.conn = conn
	c.closed = false
	c.stopCh = make(chan struct{})
	go c.watch(conn, c.stopCh)
	return nil
}

// Close implements bus.Connection. It is idempotent: calling it multiple
// times, or when never successfully Connected, never returns an error.
// Closing the underlying *amqp.Connection also closes every channel opened
// from it, which is what causes any in-flight Consume loop (consumer.go) to
// stop promptly and any delivery it was mid-handler on to be left unacked
// for RabbitMQ's own redelivery — see consumer.go for why that is correct
// per doc.go section 1.1, not a bug.
func (c *Connection) Close(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return nil
	}
	c.closed = true
	if c.stopCh != nil {
		close(c.stopCh)
		c.stopCh = nil
	}
	if c.conn != nil && !c.conn.IsClosed() {
		if err := c.conn.Close(); err != nil {
			return err
		}
	}
	return nil
}

// Channel returns a fresh *amqp.Channel on the current live connection.
// It returns ErrClosed if Close has been called, or ErrNotConnected if
// Connect has never been called or a reconnect is currently in progress
// after a drop — both are ordinary, expected conditions for Publisher and
// Consumer to retry against (see their WaitForChannel usage), never
// programmer errors.
func (c *Connection) Channel(ctx context.Context) (*amqp.Channel, error) {
	c.mu.Lock()
	closed := c.closed
	conn := c.conn
	c.mu.Unlock()

	if closed {
		return nil, ErrClosed
	}
	if conn == nil || conn.IsClosed() {
		return nil, ErrNotConnected
	}
	return conn.Channel()
}

// WaitForChannel blocks, retrying with the configured ReconnectDelay,
// until Channel succeeds, ctx is done, or the Connection is permanently
// Closed (ErrClosed, which is never retried). This is the mechanism by
// which Publisher and Consumer implement the "transient connection drop
// must never surface as a Publish/Consume error" half of the
// bus.Connection contract: they call WaitForChannel instead of Channel
// directly.
func (c *Connection) WaitForChannel(ctx context.Context) (*amqp.Channel, error) {
	delay := c.cfg.ReconnectDelay
	for {
		ch, err := c.Channel(ctx)
		if err == nil {
			return ch, nil
		}
		if err == ErrClosed {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}
	}
}

// watch runs for the lifetime of one dial's connection, waiting for it to
// close. If the closure was not caused by our own Close (stopCh not
// closed), it redials with backoff until it succeeds or stopCh closes,
// re-declares the fixed topology, and swaps it in as the current
// connection so that subsequent Channel calls succeed again — entirely
// invisibly to Publisher/Consumer callers.
func (c *Connection) watch(conn *amqp.Connection, stopCh chan struct{}) {
	notify := conn.NotifyClose(make(chan *amqp.Error, 1))
	select {
	case <-notify:
	case <-stopCh:
		return
	}

	select {
	case <-stopCh:
		return
	default:
	}

	delay := c.cfg.ReconnectDelay
	for {
		select {
		case <-stopCh:
			return
		default:
		}

		newConn, err := dialWithContext(context.Background(), c.cfg.URL)
		if err == nil {
			if err := declareFixedTopology(newConn); err != nil {
				_ = newConn.Close()
			} else {
				c.mu.Lock()
				if c.closed {
					c.mu.Unlock()
					_ = newConn.Close()
					return
				}
				c.conn = newConn
				newStopCh := make(chan struct{})
				c.stopCh = newStopCh
				c.mu.Unlock()
				go c.watch(newConn, newStopCh)
				return
			}
		}

		select {
		case <-stopCh:
			return
		case <-time.After(delay):
		}
	}
}

// replyTransport returns this Connection's single, lazily-created
// *ReplyTransport — Decision E's "one exclusive, auto-delete reply queue
// per CONNECTION" — creating it on first call and caching it for the
// lifetime of this Connection. Every *Publisher sharing this Connection
// delegates its bus.ReplyTransport methods to this SAME instance, so every
// bus.Call made through any of them shares one reply queue, as Decision E
// requires. Not part of the bus.Connection interface — an adapter-internal
// extension, like WaitForChannel.
func (c *Connection) replyTransport() *ReplyTransport {
	c.replyMu.Lock()
	defer c.replyMu.Unlock()
	if c.reply == nil {
		c.reply = newReplyTransport(c)
	}
	return c.reply
}

// replyTransportIfCreated returns this Connection's *ReplyTransport WITHOUT
// creating one — nil if replyTransport has never been called yet.
// Synchronous and non-blocking on purpose: used by Publisher.ReleaseReply
// (bus.ReplyTransport.ReleaseReply MUST itself stay synchronous), which
// only ever runs after replyTransport has already been called at least
// once earlier in the same Call (via ReplyDestination/RegisterReply), so
// the nil case is purely defensive.
func (c *Connection) replyTransportIfCreated() *ReplyTransport {
	c.replyMu.Lock()
	defer c.replyMu.Unlock()
	return c.reply
}

// dialWithContext dials url, honoring ctx cancellation even though
// amqp091-go's Dial has no native context parameter. The dial itself
// continues in the background if ctx is done first (the resulting
// connection, if any, is simply discarded and closed); this is an accepted
// trade-off to keep this adapter free of a custom net.Dialer wrapper.
func dialWithContext(ctx context.Context, url string) (*amqp.Connection, error) {
	type result struct {
		conn *amqp.Connection
		err  error
	}
	resCh := make(chan result, 1)
	go func() {
		conn, err := amqp.Dial(url)
		resCh <- result{conn: conn, err: err}
	}()

	select {
	case <-ctx.Done():
		go func() {
			if r := <-resCh; r.conn != nil {
				_ = r.conn.Close()
			}
		}()
		return nil, ctx.Err()
	case r := <-resCh:
		return r.conn, r.err
	}
}

// declareFixedTopology declares the two fixed exchanges (MainExchange,
// DLXExchange) that exist regardless of any particular source/destination
// name. Per-source queues and bindings (retry/parking queues) are declared
// lazily by Consumer.Consume the first time a given source is consumed —
// see topology.go's DeclareSourceTopology — because their names are not
// known until then. Both declarations are idempotent per the AMQP protocol
// as long as the arguments never change across calls, which they never do
// here (fixed constants).
func declareFixedTopology(conn *amqp.Connection) error {
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	if err := ch.ExchangeDeclare(MainExchange, MainExchangeType, true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.ExchangeDeclare(DLXExchange, DLXExchangeType, true, false, false, false, nil); err != nil {
		return err
	}
	return nil
}
