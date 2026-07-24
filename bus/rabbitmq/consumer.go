package rabbitmq

import (
	"context"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/JinishBhardwaj/message-bus-golang/bus"
)

// Consumer implements bus.Consumer on top of a *Connection, under the
// cycle-2 TIERED RETRY topology (see topology.go and doc.go). Its one job
// (SRP) is: declare each source's queue topology, receive deliveries,
// decode them, dispatch to a Handler selected by MessageType from the
// *bus.HandlerRegistry passed to Consume, enforce the retry-budget/poison
// rules from bus/doc.go, and translate the outcome into the right AMQP
// action. It never dials or closes a connection itself (that is
// Connection's job) and never encodes an outgoing envelope for a fresh
// Publish (that is Publisher's job) — it only ever re-encodes an
// already-decoded message when manually routing it to a retry-stage queue
// or the parking queue.
//
// # Cycle-2 rebuild: every non-ack outcome is now a manual publish, never a
// # native nack/reject
//
// Cycle 1's Nack outcome (an ordinary, transient Handler error) was a plain
// ch.Nack: the main queue's static x-dead-letter-exchange/
// x-dead-letter-routing-key arguments did the rest, natively. The
// tiered-retry topology cannot express that: a queue's dead-letter target
// is fixed at declare time, so it cannot conditionally route "to whichever
// stage this message's current retry count says it should escalate to
// next." The main queue therefore carries NO dead-letter arguments at all
// in cycle 2 (topology.go), and this file NEVER calls Nack/Reject on a
// main-queue delivery for any outcome. Instead, every non-ack outcome —
// both "retry, but escalate to the next tiered stage" (new in cycle 2) and
// "terminal, park it" (unchanged mechanism from cycle 1, now also carrying
// the tiered-stage fields) — is a single, immediate, adapter-driven manual
// publish to the correct destination queue, followed by an Ack of the
// original delivery (publish-then-ack). This is a one-shot routing
// DECISION per delivery, never a loop: there is no sleep, no polling, and
// no application-level redelivery timer anywhere in this file — the actual
// backoff/wait is still 100% native, provided entirely by each retry-stage
// queue's own x-message-ttl, and the bounce-back from a retry-stage queue's
// TTL expiry onto MainExchange is still 100% native RabbitMQ
// dead-lettering. See topology.go and deadletter.go for the full
// topology/mapping this builds on, and route.go for the pure escalation-
// target/terminal-dead-letter decision logic factored out for unit testing.
//
// A Consume call's MaxRetries option SHOULD equal len(Config.RetryTTLs)
// (the number of tiered-retry stages this consumer's Config declares) for
// the retry budget and the topology to agree on exactly when a message is
// terminally exhausted. This file defends against the two values diverging
// anyway: if a computed escalation target stage would exceed the number of
// ACTUALLY DECLARED stages, the message is terminally parked
// (failureReasonMaxRetriesExceeded) rather than published to a stage queue
// that was never declared — see route.go's nextEscalationStage.
type Consumer struct {
	conn *Connection
	cfg  Config
}

var _ bus.Consumer = (*Consumer)(nil)

// NewConsumer returns a *Consumer configured by cfg (specifically,
// cfg.RetryTTLs and cfg.Prefetch) that consumes over conn.
func NewConsumer(conn *Connection, cfg Config) *Consumer {
	return &Consumer{conn: conn, cfg: cfg.withDefaults()}
}

// Consume implements bus.Consumer. See bus/consumer.go for the full
// contract. It subscribes to every source in sources concurrently (one
// goroutine per source); a failure consuming any one source cancels the
// others (mirroring the Python adapter's asyncio.gather-without-
// return_exceptions behavior), so a caller sees the first failure rather
// than a partial, silently degraded subscription set. Each per-source loop
// is independently reconnect-transparent — see consumeSource.
func (c *Consumer) Consume(ctx context.Context, sources []string, registry *bus.HandlerRegistry, opts ...bus.ConsumeOption) error {
	options := bus.NewConsumeOptions(opts...)
	numStages := len(c.cfg.RetryTTLs)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	errs := make(chan error, len(sources))
	var wg sync.WaitGroup
	for _, source := range sources {
		wg.Add(1)
		go func(source string) {
			defer wg.Done()
			errs <- c.consumeSource(runCtx, source, registry, options, numStages)
		}(source)
	}
	go func() {
		wg.Wait()
		close(errs)
	}()

	var firstErr error
	for err := range errs {
		if err != nil && firstErr == nil {
			firstErr = err
			cancel() // stop every other source's loop, mirroring asyncio.gather.
		}
	}
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

// consumeSource is the reconnect-transparent per-source loop: whenever its
// channel dies (connection drop, or the broker closing the channel out
// from under it), it re-acquires a channel via Connection.WaitForChannel
// (which itself blocks out any in-progress reconnect), re-declares this
// source's topology, and resumes — never surfacing that as an error. Only
// ctx cancellation, or the owning Connection being permanently Closed
// (surfaced by WaitForChannel returning ErrClosed), causes this loop to
// return.
func (c *Consumer) consumeSource(ctx context.Context, source string, registry *bus.HandlerRegistry, options bus.ConsumeOptions, numStages int) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		ch, err := c.conn.WaitForChannel(ctx)
		if err != nil {
			return err
		}

		if err := c.runOnChannel(ctx, ch, source, registry, options, numStages); err != nil {
			return err
		}
		// A nil return from runOnChannel means the channel/connection died
		// from underneath us (not ctx, not a deliberate Close). Loop around
		// and reconnect transparently.
	}
}

// runOnChannel declares source's full tiered-retry topology on ch, starts
// consuming its main queue, and drives deliveries to handleDelivery until
// ch dies or ctx is done. A nil return means the caller should reconnect
// and call runOnChannel again on a fresh channel; a non-nil return means
// consumeSource itself must return that error.
func (c *Consumer) runOnChannel(ctx context.Context, ch *amqp.Channel, source string, registry *bus.HandlerRegistry, options bus.ConsumeOptions, numStages int) error {
	defer func() { _ = ch.Close() }()

	if err := DeclareSourceTopology(ch, source, c.cfg.RetryTTLs); err != nil {
		// Not something a reconnect can fix (e.g. a genuine arguments
		// mismatch against a pre-existing queue) — unrecoverable for this
		// Consume call.
		return err
	}
	if err := ch.Qos(c.cfg.Prefetch, 0, false); err != nil {
		return err
	}
	deliveries, err := ch.Consume(source, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()

		case <-closed:
			return nil

		case d, ok := <-deliveries:
			if !ok {
				return nil
			}
			c.handleDelivery(ctx, ch, source, d, registry, options, numStages)
		}
	}
}

// handleDelivery decodes, retry-budget-checks, and dispatches one delivery
// to the Handler registry selects, then applies the resulting
// ack/escalate/terminal-park outcome.
func (c *Consumer) handleDelivery(
	ctx context.Context,
	ch *amqp.Channel,
	source string,
	d amqp.Delivery,
	registry *bus.HandlerRegistry,
	options bus.ConsumeOptions,
	numStages int,
) {
	msg, decodeErr := bus.DecodeMessage(d.Body)
	if decodeErr != nil {
		c.terminalRejectRaw(ctx, ch, source, d, failureReasonDecodeError)
		return
	}
	c.logMalformedDeadLetter(ctx, msg)

	dl := decodeDeadLetter(d.Headers, source, numStages)
	msg.DeadLetter = dl

	retryCount := 0
	if dl != nil {
		retryCount = dl.RetryCount
	}

	if oc := decidePreHandler(retryCount, options.MaxRetries); oc.kind == outcomeReject {
		c.terminalRejectMessage(ctx, ch, source, d, msg, oc.reason, numStages)
		return
	}

	handler, ok := registry.Lookup(msg.MessageType)
	if !ok {
		c.terminalRejectMessage(ctx, ch, source, d, msg, failureReasonUnregisteredMessageType, numStages)
		return
	}

	handlerErr := handler(ctx, msg)

	if ctx.Err() != nil {
		// Interruption (bus/doc.go section 1.1): the handler may or may not
		// have "really" finished before cancellation; we cannot distinguish
		// the two safely, so we always err on the side of leaving this
		// delivery unacknowledged rather than risk acking (permanently
		// losing) or escalating (spuriously incrementing RetryCount for)
		// work that was aborted by the runtime, not by the message.
		// RabbitMQ will redeliver it, unchanged, once this
		// channel/connection goes away.
		return
	}

	oc := decidePostHandler(handlerErr)
	switch oc.kind {
	case outcomeAck:
		// A failed Ack here means the channel/connection died concurrently;
		// RabbitMQ will already redeliver d on its own once that happens,
		// so the error is deliberately ignored rather than surfaced. The
		// enclosing runOnChannel loop will notice the dead channel via its
		// own NotifyClose case and reconnect.
		_ = d.Ack(false)
	case outcomeReject:
		c.terminalRejectMessage(ctx, ch, source, d, msg, oc.reason, numStages)
	default: // outcomeNack: transient failure, escalate to the next tiered-retry stage.
		c.escalateToNextStage(ctx, ch, source, d, msg, retryCount, numStages)
	}
}

// logMalformedDeadLetter implements this adapter's half of the
// malformed-dead_letter logging rule: a malformed dead_letter sub-message
// carried by an incoming wire envelope MUST be logged. The core
// (bus/envelope_codec.go) deliberately stays zero-dependency and does not
// log itself — it only exposes msg.DeadLetterMalformed as a flag for
// whichever adapter decoded the message to act on. Note that msg.DeadLetter
// itself is unconditionally overwritten immediately after this call with
// the provider-surfaced value from decodeDeadLetter (bus/doc.go section 4:
// whatever the wire body claims about dead_letter is never trusted) — this
// call exists purely for the logging side effect, never to influence
// dispatch.
func (c *Consumer) logMalformedDeadLetter(ctx context.Context, msg bus.Message) {
	if msg.DeadLetterMalformed == "" {
		return
	}
	c.cfg.Logger.WarnContext(ctx, "ignoring malformed dead_letter field",
		"message_id", msg.ID,
		"reason", msg.DeadLetterMalformed,
	)
}

// terminalRejectMessage routes a successfully-decoded msg directly to its
// source's parking queue, bypassing tiered-retry escalation entirely, then
// Acks the original delivery off the main queue so it is never redelivered
// there again. See doc.go's "Terminal routing mechanics" section for why a
// manual republish (rather than a plain Nack) is necessary to reach the
// parking queue, and for the at-least-once ordering (publish-then-ack) this
// depends on. See route.go's buildTerminalDeadLetter for the exact
// dead_letter construction rules.
func (c *Consumer) terminalRejectMessage(
	ctx context.Context,
	ch *amqp.Channel,
	source string,
	d amqp.Delivery,
	msg bus.Message,
	reason string,
	numStages int,
) {
	now := time.Now().UTC()
	dl := buildTerminalDeadLetter(msg.DeadLetter, source, reason, numStages, now)
	newMsg := msg
	newMsg.DeadLetter = dl

	body, err := bus.EncodeMessage(newMsg)
	if err != nil {
		// The message decoded successfully moments ago, so this should be
		// unreachable in practice; fall back to the raw-bytes path rather
		// than lose the message.
		c.terminalRejectRaw(ctx, ch, source, d, reason)
		return
	}

	pub := amqp.Publishing{
		ContentType:  ContentType,
		DeliveryMode: amqp.Persistent,
		MessageId:    newMsg.ID,
		Timestamp:    now,
		Body:         body,
	}
	c.publishThenAck(ctx, ch, d, pub, ParkingRoutingKey(source))
}

// terminalRejectRaw routes a delivery that could not even be decoded as a
// valid envelope (failure_reason "decode_error") directly to its source's
// parking queue, forwarding the original raw bytes and AMQP headers
// unchanged (a valid dead_letter cannot be embedded in a body that is not
// valid envelope protobuf in the first place) plus one extra, adapter-only
// AMQP header — HeaderFailureReason — so operators inspecting the parking
// queue out-of-band can still see why it was parked without needing to
// parse the (by definition unparseable) body.
func (c *Consumer) terminalRejectRaw(
	ctx context.Context,
	ch *amqp.Channel,
	source string,
	d amqp.Delivery,
	reason string,
) {
	headers := amqp.Table{}
	for k, v := range d.Headers {
		headers[k] = v
	}
	headers[HeaderFailureReason] = reason

	pub := amqp.Publishing{
		Headers:         headers,
		ContentType:     d.ContentType,
		ContentEncoding: d.ContentEncoding,
		DeliveryMode:    amqp.Persistent,
		MessageId:       d.MessageId,
		Body:            d.Body,
	}
	c.publishThenAck(ctx, ch, d, pub, ParkingRoutingKey(source))
}

// escalateToNextStage routes a transiently-failed delivery to the NEXT
// tiered-retry stage's queue: retryCount + 1 (1-indexed), computed from the
// x-death-derived retryCount already read for this delivery. See
// route.go's nextEscalationStage for the guard applied here, and this
// file's own doc comment for why this escalation step must be a manual
// publish rather than a native Nack.
//
// The delivery's body and headers (including any inherited x-death) are
// forwarded unchanged: this manual publish itself deliberately does not
// touch x-death — the next NATIVE dead-letter event (this stage's own TTL
// expiry bouncing the message back onto MainExchange) is what extends it,
// exactly as RabbitMQ would for any other message already carrying an
// x-death header table.
func (c *Consumer) escalateToNextStage(
	ctx context.Context,
	ch *amqp.Channel,
	source string,
	d amqp.Delivery,
	msg bus.Message,
	retryCount int,
	numStages int,
) {
	nextStage, ok := nextEscalationStage(retryCount, numStages)
	if !ok {
		c.terminalRejectMessage(ctx, ch, source, d, msg, failureReasonMaxRetriesExceeded, numStages)
		return
	}

	headers := amqp.Table{}
	for k, v := range d.Headers {
		headers[k] = v
	}
	pub := amqp.Publishing{
		Headers:         headers,
		ContentType:     d.ContentType,
		ContentEncoding: d.ContentEncoding,
		DeliveryMode:    amqp.Persistent,
		MessageId:       d.MessageId,
		Body:            d.Body,
	}
	c.publishThenAck(ctx, ch, d, pub, RetryStageRoutingKey(source, nextStage))
}

// publishThenAck performs the shared second half of every non-ack outcome
// (escalation AND terminal parking alike): publish pub to DLXExchange under
// routingKey, and only once that publish has been accepted onto the
// channel, Ack the original delivery d off the main queue.
//
// Publishing before acking (rather than the reverse) is deliberate: if the
// process crashes between the two steps, d is simply redelivered and this
// whole routing decision runs again (at-least-once — a possible duplicate
// at routingKey, never a lost message); acking first could lose the
// message entirely if the publish then failed.
//
// If the publish itself fails because the channel/connection died
// concurrently, d is left unacknowledged (same reasoning as the ack case in
// handleDelivery) and the enclosing runOnChannel loop will reconnect and
// redeliver it.
func (c *Consumer) publishThenAck(
	ctx context.Context,
	ch *amqp.Channel,
	d amqp.Delivery,
	pub amqp.Publishing,
	routingKey string,
) {
	if err := ch.PublishWithContext(ctx, DLXExchange, routingKey, false, false, pub); err != nil {
		return
	}
	_ = d.Ack(false)
}
