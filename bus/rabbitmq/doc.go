// Package rabbitmq is the RabbitMQ adapter for the provider-agnostic
// bus package (github.com/JinishBhardwaj/message-bus-golang/bus). It is the
// ONLY package in this codebase permitted to import amqp091-go (or know any
// RabbitMQ-specific concept: exchanges, routing keys, channels, x-death,
// dead-letter arguments); every type it exports implements a bus.*
// interface (bus.Connection, bus.Publisher, bus.Consumer) and nothing it
// exports leaks an amqp091-go type into a bus core signature.
//
// This file is the canonical, exhaustive specification of the RabbitMQ
// wire topology this adapter declares and depends on — the cycle-2 TIERED
// RETRY topology (GO-RABBIT-REBUILD). It exists so that a second,
// independent language binding (the Python aio-pika adapter,
// messagebus.rabbitmq) can reproduce the exact same exchange/queue names,
// types, and arguments against the same broker, purely from reading this
// document — without ever importing this package or receiving its Config
// at runtime. Every name and argument below is either a fixed constant in
// this package (topology.go) or explicitly called out as operator-tunable
// (config.go); treat every fixed value as normative. If you change one, you
// must update this comment and the other language binding in the same
// change.
//
// # Cycle-2 rebuild: tiered, escalating-TTL retry (replaces cycle-1's
// # single fixed-TTL retry queue)
//
// Cycle 1 gave every source exactly one retry queue with one fixed TTL.
// Cycle 2 replaces that with N ORDERED retry-STAGE queues per source, each
// with its own, escalating TTL (Config.RetryTTLs, e.g. 5m -> 1h -> 6h): a
// message that fails is held for stage 1's (short) TTL, then — if it fails
// again — stage 2's (longer) TTL, and so on, up to the final configured
// stage, after which it is terminally parked rather than retried again. A
// Consume call's MaxRetries option (bus/consumer.go) MUST equal N
// (len(Config.RetryTTLs)) for this topology to behave correctly end to
// end — see consumer.go's own doc comment for what this adapter does
// defensively if a caller lets the two diverge.
//
// # Four moving parts per logical source/destination (was three in cycle 1)
//
// A single caller-chosen name — called "destination" in bus.Publisher.
// Publish and "source" (one of several) in bus.Consumer.Consume — drives
// the declaration of 2+N RabbitMQ queues and their bindings, where N is the
// number of configured retry stages. Given source = "orders.created" and
// N = 3 (the default, DefaultRetryStageTTLs) as a worked example:
//
//  1. The MAIN queue, named exactly "orders.created" (the source string,
//     verbatim, no prefix/suffix). This is the only queue a Handler ever
//     actually receives deliveries from.
//  2. N RETRY-STAGE queues, named "orders.created.retry.1",
//     "orders.created.retry.2", "orders.created.retry.3"
//     (RetryStageQueueName(source, stage) for stage in 1..N, 1-indexed —
//     matching DeadLetter.RetryStage's own 1-indexed convention).
//  3. The PARKING queue, named "orders.created.parking"
//     (source + ParkingQueueSuffix, unchanged from cycle 1). This is the
//     terminal dead-letter destination: operators inspect/replay it
//     out-of-band; this adapter's own Consumer never subscribes to it.
//
// # The two fixed exchanges (unchanged from cycle 1)
//
//   - MainExchange = "bus.topic", type "topic", durable, not auto-deleted.
//     Every Publish call publishes here, using the caller-supplied
//     destination string verbatim as the routing key. Every main queue is
//     bound here with its own name as the exact-match binding key.
//
//   - DLXExchange = "bus.dlx", type "topic", durable, not auto-deleted.
//     Used for retry-stage routing (escalation AND bounce-back), and for
//     terminal/parking routing, distinguished purely by routing key.
//
// Both exchanges are declared once, unconditionally, every time Connection.
// Connect succeeds (including after an automatic reconnect) — see
// connection.go's declareFixedTopology. Declaration is idempotent because
// the arguments never vary.
//
// # Per-source queue declaration and arguments
//
// Declared idempotently in two places (the "publish-auto-declare race
// fix"):
//
//  1. By Consumer.Consume, once per source, before it starts consuming
//     (unchanged mechanism from cycle 1).
//  2. By Publisher.Publish, the FIRST time it publishes to a given
//     destination (new in cycle 2 — see publisher.go). Without this, a
//     publish that races ahead of any consumer's own Consume call for that
//     destination has nowhere durable to be routed (MainExchange silently
//     drops a message published under a routing key no queue is yet bound
//     to) — this closes that race.
//
// Both call topology.go's DeclareSourceTopology, which is idempotent (AMQP
// queue/exchange/binding declaration is idempotent as long as arguments
// never change across calls, which they never do here) and exported
// publicly for a caller — e.g. the X-RT harness — to pre-declare a
// source's full topology up front.
//
//	MAIN queue "orders.created" arguments: NONE.
//
//	Cycle-1 note: cycle 1's main queue carried static
//	x-dead-letter-exchange/x-dead-letter-routing-key arguments, so a plain
//	Nack off the main queue was enough for RabbitMQ's own native
//	dead-lettering to route a failed delivery into (the one) retry queue,
//	with zero application code involved in the routing decision. Tiered
//	retry breaks this: a queue's dead-letter arguments are fixed at declare
//	time and cannot vary per message, so a single, static main-queue
//	argument can only ever route to ONE retry stage, never to "whichever
//	stage this message's retry_count says it should escalate to next."
//	There is no purely-declarative way to make a reject's destination
//	depend on how many times this exact message has already failed.
//	Consequently, in cycle 2, the main queue carries NO dead-letter
//	arguments at all, and consumer.go NEVER calls Nack/Reject on a
//	main-queue delivery for any outcome: every non-ack outcome
//	(retry-escalation AND terminal-parking alike) is instead a single,
//	immediate, adapter-driven manual publish to the correct destination
//	queue, followed by an Ack of the original delivery (publish-then-ack,
//	exactly the pattern cycle 1 already used ONLY for its terminal/parking
//	outcome — cycle 2 generalizes that same pattern to every outcome). This
//	is a one-shot routing DECISION, not a retry LOOP: there is no sleep, no
//	polling, and no application-level re-delivery timer anywhere in this
//	package — the actual backoff/wait is still 100% native, provided
//	entirely by each retry-stage queue's own x-message-ttl below. See
//	consumer.go for the exact decision procedure.
//
//	RETRY-STAGE queue "orders.created.retry.<stage>" arguments (for stage
//	in 1..N):
//	  x-dead-letter-exchange:    "bus.topic"               (MainExchange)
//	  x-dead-letter-routing-key: "orders.created"          (source, verbatim
//	                             -- identical for EVERY stage: every stage
//	                             bounces back to the SAME main queue when
//	                             its own TTL expires. This one hop -- retry
//	                             -stage TTL expiry back onto MainExchange
//	                             -- is pure native RabbitMQ dead-lettering,
//	                             zero adapter code involved, exactly like
//	                             cycle 1's single retry queue.)
//	  x-message-ttl:             Config.RetryTTLs[stage-1], in whole
//	                             milliseconds (e.g. stage 1 -> 300000 (5m),
//	                             stage 2 -> 3600000 (1h), stage 3 ->
//	                             21600000 (6h), for the 3-stage default
//	                             DefaultRetryStageTTLs).
//	RETRY-STAGE queue binding: exchange "bus.dlx", routing key
//	  "orders.created.retry.<stage>" (RetryStageRoutingKey(source, stage),
//	  always identical to the queue's own name -- this package deliberately
//	  never distinguishes "queue name" from "binding key" anywhere, to keep
//	  the topology unambiguous for a second-language implementer).
//
//	PARKING queue "orders.created.parking" arguments: none (unchanged from
//	cycle 1).
//	PARKING queue binding: exchange "bus.dlx", routing key
//	  "orders.created.parking" (unchanged from cycle 1).
//
// # Stage escalation, in one sentence
//
// On an ordinary (non-poison, under-budget) handler failure, the adapter
// computes nextStage = currentRetryCount + 1 (1-indexed; see deadletter.go
// for exactly how currentRetryCount is derived from the incoming
// delivery's native x-death header) and manually publishes the ORIGINAL
// delivery's bytes/headers, UNCHANGED, to DLXExchange under
// RetryStageRoutingKey(source, nextStage), then Acks the original delivery
// off the main queue. From that point on, everything is native again: the
// target stage queue holds the message for its own TTL, then RabbitMQ's
// own dead-lettering bounces it back onto MainExchange (routing key =
// source) for redelivery, appending a fresh, genuinely native x-death entry
// (reason: "expired", queue: "orders.created.retry.<nextStage>") that the
// NEXT delivery's stage computation reads. See deadletter.go and
// consumer.go for the full, precise algorithm and code.
//
// # Terminal routing mechanics: how a Reject reaches parking, not a retry
// # stage
//
// For every terminal outcome — an explicit Handler Reject(reason, err), the
// pre-Handler max_retries_exceeded budget check, an unregistered_message_
// type Lookup miss, or a hard envelope decode failure — this adapter does
// NOT Nack/Reject the original delivery at all (there being no main-queue
// dead-letter argument to fall back on in the first place — see above).
// Instead (consumer.go: terminalRejectMessage / terminalRejectRaw /
// publishThenAck) it:
//
//  1. Explicitly PUBLISHES a (possibly modified — see below) copy of the
//     message directly to DLXExchange with routing key
//     "orders.created.parking" (ParkingRoutingKey(source)), landing it in
//     the parking queue directly, bypassing every retry-stage queue
//     entirely.
//  2. Only once that publish has been accepted onto the channel, ACKs the
//     original delivery off the main queue, so it is never redelivered
//     there again.
//
// Publish-then-ack (never the reverse) preserves at-least-once delivery: a
// crash between the two steps simply causes the whole delivery (still
// unacked on the main queue) to be redelivered and this terminal path to
// run again — a possible duplicate in the parking queue, never a lost
// message. If the publish itself fails (e.g. the connection died at that
// exact moment), the original delivery is left unacknowledged and the
// Consume loop's own reconnect logic will redeliver it, exactly like any
// other interruption (see below).
//
// This still satisfies bus/doc.go's requirement that a Reject "MUST route
// [the message] to the provider's native dead-letter mechanism": the
// message ends up in a durable queue fed by DLXExchange, inspectable and
// replayable by operators exactly like a retry-stage queue is — it is
// simply reached by an explicit publish rather than by relying on any
// static queue argument.
//
// For a Reject that started from a message which DID decode successfully,
// this adapter re-encodes the message as a fresh envelope with dead_letter
// populated/updated per route.go's buildTerminalDeadLetter — RetryCount,
// OriginalRoutingKey, History, and RetryStage carried forward from whatever
// they already were (or defaulted to 1/source/nil/1 respectively if this is
// the message's first-ever dead-letter event), FailureReason set to the
// terminal reason (falling back to "poison_message" if empty), DeathAt set
// to now, MaxRetryStages set to the number of configured stages — before
// publishing it to parking. This keeps the parking queue's contents
// wire-compatible with every other language binding's envelope decoder.
//
// For a hard envelope decode failure (failure_reason "decode_error"), no
// valid envelope can be constructed from the body at all — that is the
// entire reason it is being rejected — so this adapter instead forwards the
// ORIGINAL raw bytes and AMQP headers unchanged, adding exactly one extra,
// adapter-only, non-envelope AMQP header: HeaderFailureReason
// ("x-bus-failure-reason") = "decode_error". This header is transport-only
// plumbing (like x-death itself), never part of the envelope on the wire,
// and exists purely so an operator inspecting the parking queue can see why
// a message that cannot be parsed as an envelope was parked, without this
// adapter needing to guess at a shape to force it into.
//
// # Interruption vs. dead-letter: what happens on ctx cancel, shutdown, or
// # a dropped connection mid-handler
//
// Per bus/doc.go section 1.1, none of these are ever a Nack/escalation:
// this adapter never explicitly nacks, rejects, or manually re-routes a
// delivery on the runtime's behalf. Concretely:
//
//   - ctx cancelled while a Handler is running: the Handler is expected to
//     notice and return promptly (bus/consumer.go's Handler contract). Once
//     it returns, if ctx is already done, this adapter leaves the delivery
//     unacknowledged and stops consuming that source (its consumeSource
//     loop returns ctx.Err()) rather than guessing whether the Handler's
//     return value reflects real completion or an aborted attempt.
//   - Connection.Close called (graceful shutdown): closing the underlying
//     *amqp.Connection closes every channel opened from it. Any delivery a
//     Handler was mid-processing on that channel is, from RabbitMQ's point
//     of view, simply an unacked delivery on a channel that has gone away —
//     RabbitMQ requeues it for redelivery on its own, unchanged, with no
//     x-death event and no code in this adapter involved.
//   - The underlying TCP connection drops unexpectedly while a Handler is
//     running: identical outcome to the line above — RabbitMQ notices the
//     connection is gone and requeues any of its unacked deliveries.
//     Connection's background watcher (connection.go) then reconnects
//     transparently; consumer.go's consumeSource loop notices its
//     channel's own NotifyClose signal, reconnects via
//     Connection.WaitForChannel, and resumes consuming this source —
//     surfacing none of this as an error to the caller.
//
// In every one of these cases, the message that was in flight is
// redelivered later with dead_letter (if any) completely unchanged from
// before the interruption, because no x-death event occurred — exactly as
// bus/doc.go section 1.1 requires.
package rabbitmq
