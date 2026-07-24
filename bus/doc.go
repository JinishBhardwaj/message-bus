// Package bus defines the provider-agnostic core of the message bus: the
// Message and DeadLetter types (see message.go), the envelope
// (de)serialization codec (see envelope_codec.go), and the Publisher,
// Consumer, and Connection interfaces (see publisher.go, consumer.go,
// connection.go). It has zero dependencies on any specific broker client
// library; broker-specific adapters (e.g. bus/rabbitmq) live in their own
// packages and depend on this one, never the other way around. It also has
// exactly one dependency on a wire-contract artifact —
// github.com/JinishBhardwaj/message-bus-contracts/envelope — and never on
// the separate message-bus-business-messages artifact: this package MUST
// remain forever ignorant of any concrete business request/event/response
// type, exactly as the envelope contract itself is (see that module's
// envelope.proto and DESIGN.md).
//
// # Cycle-2: protobuf envelope, multi-queue registry-driven Consume
//
// As of cycle 2, this package's wire representation is the protobuf
// envelope defined by messagebus.envelope.v1.Envelope (the
// message-bus-contracts/envelope module), not the cycle-1 JSON envelope
// (docs/envelope.md in this repo, kept only as historical prose for fields
// whose semantics are unchanged — see that module's DESIGN.md Section 6 for
// exactly where the two differ). This is a hard swap, not a parallel path:
// there is no JSON codec left in this package, and Message no longer has a
// content_type field — see "Retirement of content_type" below.
//
// Consume also changed shape in cycle 2: instead of one source and one
// Handler per call, Consume takes multiple sources and a shared
// *HandlerRegistry (consumer.go) that dispatches each delivered Message to
// the Handler registered for that message's MessageType. See consumer.go
// for the full HandlerRegistry seam.
//
// # Ack / Nack / Reject / retry / dead-letter contract
//
// This section is the single, canonical, provider-agnostic specification
// of delivery-outcome semantics for this bus. Every Consumer/Publisher
// implementation, in this language or any other binding of this bus (e.g.
// a Python implementation), MUST produce identical caller-observable
// behavior per this contract, so that a caller cannot tell which provider
// or which language binding is underneath a Publisher/Consumer pair
// (Liskov substitutability across providers and across languages). This
// document does not define the wire shape of a message — that is
// messagebus.envelope.v1.Envelope (message-bus-contracts/envelope) — only
// what happens to a message's delivery lifecycle.
//
// ## 1. The three outcomes
//
// Every single delivery of a Message to a Handler ends in exactly one of
// three outcomes, determined entirely by what the Handler returns after a
// HandlerRegistry has dispatched to it (consumer.go):
//
//   - Ack ("acknowledge"): the Handler returned nil. The message is
//     considered successfully and completely processed. The provider MUST
//     permanently and irrevocably remove it from the source (queue/
//     topic/partition offset/etc.) — it will never be delivered again to
//     this or any other consumer of the same source. An adapter MUST NOT
//     send the provider's ack signal until after the Handler has returned
//     nil; ack-before-processing ("optimistic ack") is forbidden by this
//     contract because it breaks the at-least-once guarantee in section 3.
//
//   - Nack ("negative-acknowledge" / retry): the Handler returned a
//     non-nil error that is not a Reject error (i.e. IsReject(err) is
//     false). This signals a transient failure: the same logical message
//     SHOULD be retried, subject to the retry budget in section 2 rule 4
//     below. A Nack IS a dead-letter event, and the provider MUST use its
//     own native dead-lettering mechanism to accomplish the retry — an
//     app-level requeue loop that bypasses the provider's native
//     dead-letter bookkeeping is NOT conformant (e.g. RabbitMQ basic.nack
//     routed through a configured DLX back onto the original queue,
//     Kafka's own dead-letter-topic-and-retry conventions, or NATS
//     JetStream's max-deliver/backoff — the specific mechanism, ordering,
//     and backoff curve remain provider-specific and unmandated here).
//     What IS mandated, uniformly, is that every single Nack causes
//     Message.DeadLetter to be created (on the first Nack of this
//     message) or have its RetryCount incremented (on every subsequent
//     Nack) before the message is next dispatched to a Handler.
//     Message.DeadLetter.RetryCount is therefore always >= 1 on any
//     redelivery that has been Nacked at least once, and it is populated
//     and incremented throughout the whole retry cycle — it is NEVER
//     withheld until some final/terminal attempt. See sections 2 and 4
//     below for the full retry-budget and dead-letter-surfacing contract.
//
//   - Reject (poison, no redelivery): the Handler returned an error for
//     which IsReject(err) is true (constructed via Reject(reason, err)),
//     OR the message was determined to be poison before any Handler was
//     ever dispatched to (see section 2). This signals a permanent
//     failure: this exact message must never be redelivered for
//     reprocessing by a Handler again. The provider MUST route it to its
//     native dead-letter mechanism (RabbitMQ DLX, Kafka dead-letter topic,
//     NATS equivalent, etc.) rather than discarding it silently, so
//     operators retain the ability to inspect/replay it out-of-band. If
//     the provider has no dead-letter mechanism at all, the adapter MUST
//     document that limitation explicitly; silent message loss is never
//     conformant.
//
// A Handler MUST cause exactly one of these three outcomes whenever it
// returns — there is no "do nothing" fourth outcome for a Handler that has
// returned. See "Interruption vs. Nack" immediately below for the one case
// where a Handler does not return at all.
//
// ## 1.1 Interruption vs. Nack
//
// An interruption that prevents a Handler from ever returning — cooperative
// ctx/task cancellation, graceful consumer shutdown, or a connection
// reconnect that occurs while a Handler is still running — is caused by the
// runtime environment, never by the message, and MUST NOT be treated as a
// Nack. A Consumer implementation MUST simply leave that delivery
// unacknowledged and let the provider's own unacked-delivery mechanics
// govern what happens next (e.g. RabbitMQ redelivers an unacked delivery,
// with the AMQP redelivered flag set to true, once the channel/connection
// that held it closes) — it MUST NOT explicitly nack/reject the delivery on
// the provider's behalf as a substitute for a real Handler outcome. This is
// a plain unacked redelivery, not a dead-letter event, and it therefore:
//
//   - does NOT increment Message.DeadLetter.RetryCount,
//   - does NOT create Message.DeadLetter if it was previously nil, and
//   - redelivers the message to a Handler again with Message.DeadLetter
//     (including RetryCount, if any) unchanged from before the
//     interruption — there is nothing for such a redelivery to source an
//     increment from, since no x-death (or equivalent) event occurred.
//
// "Nack" is reserved strictly for outcome 2 above: a Handler ran to
// completion and returned a non-nil error that is not a Reject error. Only
// that case is a genuine transient handler failure, and only that case is a
// dead-letter event that increments RetryCount — via the provider's own
// native reject-to-DLX (or equivalent) mechanism, never via an app-level
// requeue loop, and never as a Consumer implementation's response to an
// interruption.
//
// ## 2. What counts as a poison message
//
// A message is poison — and MUST be Rejected rather than Nacked, whether or
// not a Handler ever explicitly said so — under any of the following
// conditions:
//
//  1. Explicit rejection: a Handler returned Reject(reason, err). In
//     practice, the most common reason a typed handler adapter (built on
//     top of HandlerRegistry — see consumer.go) supplies here is
//     "payload_decode_error": the envelope decoded fine and MessageType
//     matched a registered Handler, but unpacking Message.Payload's Any
//     into that Handler's expected concrete type failed (e.g. a schema
//     mismatch between producer and consumer, or corrupt bytes inside
//     Any). Rejecting with a reason is always the caller/handler's choice;
//     core bus does not itself unpack Any or assign this reason — it only
//     defines the failure_reason vocabulary slot for it.
//
//  2. Hard envelope decode failure: the raw message body fails to decode
//     per the required-field rules documented on
//     messageFromWireEnvelope/newWireEnvelope (envelope_codec.go) —
//     malformed protobuf bytes, or a missing/invalid required field (id
//     absent or not a canonical UUID, created_at absent, payload absent).
//     See DecodeError / IsDecodeError in envelope_codec.go. Such a message
//     can never be successfully decoded no matter how many times it is
//     redelivered, so retrying it (Nack) can never help. A Consumer
//     implementation MUST detect this before ever dispatching to a
//     Handler — no Handler is ever invoked for a message that fails to
//     decode — and MUST Reject it directly with failure_reason
//     "decode_error". (Note: a malformed dead_letter sub-message is
//     explicitly NOT a hard decode failure — that field alone soft-fails
//     to absent, logged via Message.DeadLetterMalformed, and the message
//     decodes and is dispatched normally.)
//
//  3. Unregistered message type: the envelope decoded fine, but
//     HandlerRegistry.Lookup (consumer.go) found no Handler registered for
//     the decoded Message's MessageType. This is a permanent condition for
//     this message as delivered to this particular consumer — it MUST be
//     Rejected with failure_reason "unregistered_message_type", never
//     Nacked, before any Handler is invoked. This supersedes cycle-1's
//     "unsupported_content_type": where a cycle-1 consumer rejected an
//     unrecognized content_type before attempting to interpret payload, a
//     cycle-2 consumer instead rejects an unrecognized message_type before
//     ever reaching a Handler at all — see the envelope contract's
//     DESIGN.md Section 3 for the full rationale, including why
//     "payload_decode_error" (rule 1 above) is now a distinct, separate
//     reason from this one.
//
//  4. Retry ceiling exceeded: before dispatching to any Handler for any
//     delivery, a Consumer implementation MUST inspect the incoming
//     message's Message.DeadLetter.RetryCount (treating a nil DeadLetter
//     as a retry count of zero) against the retry budget in effect for
//     this Consume call — ConsumeOptions.MaxRetries (consumer.go), which
//     defaults to DefaultMaxRetries (5) unless overridden via
//     WithMaxRetries. Once
//     RetryCount >= MaxRetries, the Consumer implementation MUST NOT
//     dispatch to a Handler for that delivery — it MUST instead perform a
//     terminal Reject directly, with failure_reason
//     "max_retries_exceeded", routing the message to the provider's
//     terminal dead-letter/parking destination so it is never delivered
//     to a Handler again. RetryCount used for this comparison is always
//     provider-surfaced (see section 4) — never a private counter
//     hand-maintained by core or by a Consumer implementation — so the
//     budget check is entirely derivable from the message itself.
//
// Poison messages are always surfaced to dead-letter infrastructure with a
// non-empty failure_reason, using a small, stable vocabulary rather than
// free-form text, so that dead-letter consumers/tooling can branch on it
// programmatically. The full cycle-2 vocabulary (mirroring
// message-bus-contracts/envelope's DESIGN.md Section 3 exactly — a change
// to one that contradicts the other is a bug) is:
//
//	Value                        Meaning                                            Terminal?
//	decode_error                 Hard envelope decode failure (rule 2).            Yes (poison)
//	unregistered_message_type    No Handler registered for MessageType (rule 3).   Yes (poison)
//	payload_decode_error         A registered Handler's Any-unpack failed (rule 1). Yes (poison)
//	max_retries_exceeded         Retry budget exhausted (rule 4).                  Yes (bus-assigned terminal)
//	rejected                     Broker-native in-flight retry-hop reason,          No (in-flight hop)
//	                             passed through as-is (e.g. RabbitMQ x-death
//	                             reason: rejected) during an ordinary in-budget
//	                             retry cycle.
//	rpc_timeout                  An RPC framework's watchdog gave up waiting for a No (in-flight hop)
//	                             reply within its configured timeout. Meaningful
//	                             only once reply_to/correlation_id-based RPC is
//	                             built on top of this package (not itself
//	                             assigned by bus core).
//	reply_undeliverable          An RPC handler produced a reply, but publishing  No (in-flight hop)
//	                             it to reply_to failed. Same "layered on top,
//	                             not bus-core-assigned" caveat as rpc_timeout.
//
// "decode_error" (rule 2), "unregistered_message_type" (rule 3), and
// whatever reason a Handler supplies to Reject explicitly (rule 1,
// including "payload_decode_error") are the bus-assigned terminal poison
// reasons: the message itself, not just the current attempt, can never
// succeed against this consumer. "max_retries_exceeded" (rule 4) is
// different: it is the one bus-assigned terminal failure_reason for a
// non-poison message — every ordinary Nack either starts another retry
// cycle (while under budget) or hits the rule 4 pre-dispatch check (once
// over budget) and is Rejected with this reason; there is no other terminal
// reason an ordinary Handler error can produce.
//
// These bus-assigned reasons are distinct from provider-native,
// non-terminal, in-flight dead-letter-hop reasons such as "rejected",
// "rpc_timeout", "reply_undeliverable", and others not enumerated here
// (e.g. RabbitMQ's "expired", "maxlen"): those come from the broker's own
// dead-letter metadata (e.g. RabbitMQ's x-death header) or from an
// RPC-framework layer built on top of this package, on a message that is
// still cycling within its retry budget. They are never assigned by this
// package or by a Consumer implementation, and MUST NOT be confused with a
// terminal outcome — a message whose Message.DeadLetter.FailureReason
// currently reads "rejected" may still be dispatched to a Handler again on
// its next delivery attempt, exactly like any other in-budget dead-letter
// hop. This lets downstream tooling distinguish bus-assigned
// terminal/poison reasons from provider-native, still-in-flight hop
// reasons, and from ordinary retry exhaustion.
//
// ### Retirement of content_type / unsupported_content_type
//
// Cycle-1's JSON envelope required a content_type field, and
// "unsupported_content_type" was the failure_reason a consumer emitted when
// it could not interpret payload under that content_type. Neither exists in
// cycle 2: messagebus.envelope.v1.Envelope has no content_type field at
// all, and Message (message.go) has no ContentType field. The job
// content_type did is now split across two more precise mechanisms instead:
// Payload is a google.protobuf.Any (self-describing via its own type_url —
// there is no more encoding ambiguity for a MIME string to resolve), and
// MessageType is the typed-dispatch key a HandlerRegistry looks up (rule 3
// above, "unregistered_message_type") before a Handler ever gets a chance
// to fail unpacking Payload itself (rule 1 above, "payload_decode_error", a
// case cycle-1's single content_type string could not distinguish from
// "unrecognized type" at all). Any code branching on
// failure_reason == "unsupported_content_type" from a cycle-1 binding MUST
// be updated to branch on both "unregistered_message_type" and
// "payload_decode_error" when migrating to this cycle-2 core.
//
// ## 3. Redelivery expectations
//
// This bus guarantees at-least-once delivery: a Handler MAY be invoked more
// than once for the same logical message (same Message.ID) — after a Nack,
// after a crash/redeploy of the consumer between delivery and ack, or after
// an interruption (ctx cancellation, shutdown, or connection drop/reconnect)
// that occurs before an in-flight ack is confirmed by the provider. Per
// section 1.1, only the first of these (Nack) is a dead-letter event that
// increments Message.DeadLetter.RetryCount; the others are plain unacked
// redeliveries that leave Message.DeadLetter exactly as it was. Exactly-once
// delivery is explicitly NOT guaranteed by this contract at the bus layer.
// Consequences for implementers:
//
//   - Handlers MUST be written to be idempotent with respect to Message.ID:
//     processing the same message twice must be safe.
//   - Message.ID MUST remain identical across every redelivery of the same
//     logical message — an adapter MUST NOT mint a new ID on redelivery,
//     and a Handler MUST NOT rely on ID uniqueness per delivery attempt,
//     only per logical message.
//   - Ordering across redeliveries relative to other, unrelated messages is
//     NOT guaranteed by this contract; only within a single provider's own
//     ordering guarantees (which are out of scope here) does any ordering
//     hold.
//   - There is no guaranteed upper bound on redelivery delay from this
//     contract alone; a provider adapter MAY implement backoff (e.g. this
//     bus's tiered-retry design — see DeadLetter.RetryStage/MaxRetryStages
//     in message.go and message-bus-contracts/envelope's DESIGN.md Section
//     2 for the escalating-TTL-stage contract this core representation
//     expresses; the actual retry-queue topology that produces these
//     values is a provider adapter's concern, not core's). Callers needing
//     a specific backoff/ceiling behavior should consult the specific
//     adapter's documentation for its configuration, while still being
//     guaranteed the section 2 rule 4 ceiling eventually applies.
//
// ## 4. How dead-lettering is surfaced to callers, and the retry budget
//
// There is exactly one surfacing mechanism, and it is uniform across every
// provider: when a Handler is dispatched a Message that has previously been
// through at least one Nack/dead-letter cycle, Message.DeadLetter is
// non-nil, with RetryCount >= 1, populated per message.go (RetryCount,
// OriginalRoutingKey, FailureReason, DeathAt, optional History, RetryStage,
// MaxRetryStages). On a message's first-ever delivery attempt,
// Message.DeadLetter is nil. RetryCount counts dead-letter events, not
// delivery attempts, and — per section 1 above — it is created/incremented
// on every single Nack throughout the retry cycle, never withheld until a
// final or terminal attempt: a Handler observing RetryCount == 2 knows this
// message has already been dead-lettered and redelivered twice, with two
// more attempts budgeted before DefaultMaxRetries (5) is reached, absent an
// override.
//
// RetryCount is always provider-surfaced: an adapter derives it, on every
// delivery, from the broker's own native retry/dead-letter bookkeeping
// (RabbitMQ: the x-death header) — it is never a separate, hand-rolled
// delivery counter maintained by this package or by any Consumer
// implementation. This is what makes the retry budget
// (ConsumeOptions.MaxRetries, consumer.go) provider-agnostic and stateless
// from the consumer's point of view: the message itself carries all the
// state a Consumer implementation needs to decide, before ever dispatching
// to a Handler, whether to proceed normally or convert directly to a
// terminal Reject per section 2 rule 4 above.
//
// There is deliberately no separate API for this beyond ConsumeOptions (no
// extra Consumer method, no "redelivered" flag, no delivery-attempt counter
// outside of DeadLetter) — this keeps Consumer's surface area minimal
// (ISP) and keeps redelivery history exactly where the envelope contract
// already put it: inside the envelope itself, so it survives being
// re-published, forwarded, or inspected out-of-band by tooling that has no
// notion of "Consumer" at all. A Handler that wants different behavior on a
// redelivered message beyond the built-in retry budget (e.g. logging
// progressively louder as Message.DeadLetter.RetryCount climbs) does so by
// reading that field directly — nothing more is provided or needed.
//
// Translating a specific provider's native retry/redelivery metadata (e.g.
// RabbitMQ's x-death header) into Message.DeadLetter — including deriving
// RetryStage and MaxRetryStages from that provider's own tiered-retry-queue
// topology — is entirely that provider's adapter's responsibility; this
// package defines only the resulting shape (DeadLetter, in message.go), the
// rule that it must be populated/incremented on every Nack, and the
// retry-budget enforcement contract (ConsumeOptions, consumer.go).
//
// ## 5. Errors returned directly by Publish / Consume
//
// The error returned by Publisher.Publish or by Consumer.Consume itself is
// a distinct concern from the per-message ack/nack/reject outcome above:
//
//   - Publish's error return reports whether that one Publish call's
//     message was durably accepted by the broker — it carries no
//     information about any consumer's eventual ack/nack/reject of that
//     message, which by definition hasn't happened yet.
//   - Consume's error return reports why the entire subscription loop
//     stopped (ctx cancellation, or an unrecoverable connection failure per
//     the Connection contract in connection.go) — it is not, and must
//     never be conflated with, the outcome of any individual delivery,
//     which is always communicated back through the dispatched Handler's
//     return value as described above.
package bus
