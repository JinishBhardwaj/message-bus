# Message Envelope: Prose Companion

Status: CANONICAL prose companion. Applies to: all producers and consumers
of this message bus, in any language, on any provider.

**The field-level source of truth for the on-wire envelope shape is
[`envelope.proto`](https://github.com/JinishBhardwaj/message-bus-contracts/blob/main/envelope/proto/messagebus/envelope/v1/envelope.proto)
and its companion
[`DESIGN.md`](https://github.com/JinishBhardwaj/message-bus-contracts/blob/main/envelope/proto/messagebus/envelope/v1/DESIGN.md),
both in the sibling [`message-bus-contracts`](https://github.com/JinishBhardwaj/message-bus-contracts)
repo's `envelope` module.** This document does not repeat the field-by-field
`.proto` reference (message/field names, types, required-ness table) — it
exists only to explain, in prose, the parts of the contract that a `.proto`
file cannot express on its own: the ack/nack/reject delivery contract, the
tiered-retry topology, the codec requiredness rules, the `failure_reason`
vocabulary, and RPC. If this document and `envelope.proto`/`DESIGN.md` ever
disagree, the `.proto` + `DESIGN.md` win — treat a disagreement as a bug in
this file.

This document is mirrored, in intent (not verbatim byte-for-byte, since each
language binding's own docs reference its own source paths), by
`message-bus-python`'s `docs/envelope.md`. Both describe the exact same wire
contract; a change to the *meaning* of anything below must land in both.

## 1. What changed from the cycle-1 JSON envelope

This bus's wire format is now the protobuf envelope
`messagebus.envelope.v1.Envelope` (binary protobuf bytes on the wire), not
JSON. There is no parallel/transition path — this was a hard swap. Notably:

- `content_type` no longer exists. `payload` (`google.protobuf.Any`) is
  self-describing via its own type URL, and `message_type` (the payload's
  bare, fully-qualified proto name) is the typed-dispatch key a
  `HandlerRegistry` uses to route a decoded message to a handler — see
  Section 4 for how this splits `content_type`'s old job into two more
  precise failure modes.
- `dead_letter` gained tiered-retry-stage fields (`retry_stage`,
  `max_retry_stages`) to support the new escalating-TTL retry topology
  (Section 3), instead of cycle-1's single fixed-TTL retry queue.
- `reply_to`/`correlation_id` (correlation_id already existed in cycle 1;
  `reply_to` is new) formalize request/reply RPC as a first-class envelope
  concept (Section 6).
- `headers` values widened from `string` to `google.protobuf.Any`, so a
  header can carry a typed proto value directly.

## 2. The ack / nack / reject contract

Every delivery of a message to a handler ends in exactly one of three
outcomes. This is the full, canonical, provider-agnostic specification —
see [`bus/doc.go`](../bus/doc.go) for the authoritative version with
complete rationale; this is a condensed summary.

| Outcome | Trigger | Effect |
|---|---|---|
| **Ack** | Handler returned `nil`. | Permanently, irrevocably removed. Never redelivered. |
| **Nack** | Handler returned a non-nil error that is not a `Reject` error. | Transient failure. The provider's own *native* dead-letter mechanism retries it (never an app-level requeue loop), creating/incrementing `dead_letter` on every cycle. |
| **Reject** | Handler returned `Reject(reason, err)`, or the message was determined to be poison *before* any handler ran (envelope decode failure, unregistered `message_type`, or retry budget exhausted). | Permanent failure. Routed to the provider's terminal dead-letter/parking destination. Never redelivered to a handler again, never silently dropped. |

**Interruption is not a dead-letter event.** A handler that never returns —
ctx/task cancellation, graceful shutdown, or a connection drop while it was
still running — leaves the delivery unacknowledged; the provider's own
unacked-redelivery mechanics take over. This does **not** increment
`dead_letter.retry_count` or create a `dead_letter` that did not already
exist. Only a handler that ran to completion and returned a non-nil,
non-`Reject` error is a Nack.

## 3. Tiered-retry topology

Each source (queue/topic) has *N* ordered retry **stages**, each with its
own, escalating TTL — e.g. the default is 3 stages: 5 minutes → 1 hour → 6
hours. `N` is a per-source configuration value (`max_retries` in envelope
terms, `Config.RetryTTLs`/`retry_ttls_ms` in this repo's RabbitMQ adapter —
see the root README's config table), not a fixed global constant, so
different sources on the same bus may configure different stage counts.

The escalation cycle, expressed purely in terms of `dead_letter`, without
any provider-specific vocabulary:

1. A handler Nacks a message (its first-ever dead-letter event). It is
   escalated to **stage 1**'s retry queue and held for stage 1's TTL.
   `dead_letter.retry_stage` is set to `1`.
2. When stage 1's TTL expires, the provider's own native dead-letter
   mechanism bounces the message back to the main queue for redelivery to
   a handler — zero application code involved in that hop.
3. If the handler Nacks again, the message escalates to **stage 2** (a
   longer TTL), and so on, up through the final configured stage.
4. A handler failure at the **final** stage does not escalate further —
   the message is Rejected to the terminal parking/notification
   destination instead, with `failure_reason` `"max_retries_exceeded"`.

`dead_letter.retry_stage` (1-indexed) tells a handler which stage a
redelivered message is currently at; `dead_letter.max_retry_stages` is the
source's configured stage count at the time of the most recent dead-letter
event. A message is at its terminal stage once
`retry_stage >= max_retry_stages`. In the current escalation policy, a
handler failure always escalates exactly one stage per dead-letter event,
so `retry_stage == retry_count` for every dead-lettered message today — the
two fields are nonetheless independent, so a future escalation policy
(e.g. more than one attempt permitted within a stage) remains representable
without a schema change.

`x-death`-style stage routing (RabbitMQ specifics): a provider adapter
derives `retry_count`/`retry_stage` from whatever *native* retry/dead-letter
bookkeeping that provider exposes — in this repo's RabbitMQ adapter, the
AMQP `x-death` header array, whose queue name at each hop identifies which
retry-stage queue the message just came from. This translation is entirely
the adapter's concern; core `bus` only defines the resulting `DeadLetter`
shape and the rule that it is populated/incremented on every dead-letter
event. See `bus/rabbitmq/doc.go` for the full, exhaustive RabbitMQ topology
specification (exchange/queue names, arguments, bindings) that any other
language's RabbitMQ adapter must reproduce byte-for-byte to interoperate.

## 4. Codec requiredness contract (authoritative)

The envelope codec's required-field rules are **authoritative** — a
producer or consumer binding MUST enforce them exactly as described here,
not as a matter of convention:

- **`id`, `created_at`, and `payload` are hard-required.** A wire message
  missing any of these — or with `id` not a canonical lowercase-hyphenated
  UUID string — fails to decode entirely. This is a hard decode failure:
  the message is poison (`failure_reason` `"decode_error"`), and it MUST be
  Rejected directly, with no handler ever invoked for it, because no amount
  of redelivery can make an intrinsically malformed envelope decode
  successfully.
- **A malformed `dead_letter` sub-message SOFT-fails.** Unlike the fields
  above, a `dead_letter` sub-message that is present but missing one of
  *its own* required sub-fields (`retry_count`, `original_routing_key`,
  `failure_reason`, `death_at`) does **not** fail the overall envelope
  decode. Instead, the decoder treats `dead_letter` as absent (`nil`),
  raises a `dead_letter_malformed` flag (`Message.DeadLetterMalformed` in
  this repo) that the caller — typically a provider adapter — MUST log, and
  delivery proceeds normally, exactly as if this were the message's
  first-ever delivery attempt. This is the one deliberate softness in the
  codec contract, because dead-letter metadata is diagnostic, not
  business-critical, and a producer/adapter bug in populating it should
  never itself become a reason to lose or poison-park an otherwise valid
  message.

Both Go and Python implementations enforce this identically (Go is the
reference implementation this rule was reconciled against; see this
project's build history for the cross-language parity correction that made
Python's decoder match Go's presence-checking field-for-field).

## 5. `failure_reason` vocabulary

`dead_letter.failure_reason` is a plain string (not a proto enum) so new
values can be added additively, in a documentation update only, with no
schema change. The full vocabulary:

| Value | Meaning | Terminal? |
|---|---|---|
| `decode_error` | Hard envelope decode failure (Section 4). | Yes (poison) |
| `unregistered_message_type` | The envelope decoded fine, but no handler is registered for its `message_type`. | Yes (poison) |
| `payload_decode_error` | `message_type` matched a registered handler, but unpacking `payload`'s `Any` into that handler's expected concrete type failed (schema mismatch, corrupt bytes). | Yes (poison) |
| `max_retries_exceeded` | The retry budget (`max_retries` / configured stage count) is exhausted. The one bus-assigned terminal reason for an otherwise non-poison message. | Yes (bus-assigned terminal) |
| `rejected` | Broker-native, non-terminal hop reason, passed through as-is during an ordinary in-budget retry cycle (e.g. RabbitMQ `x-death` reason `rejected`). | No (in-flight hop) |
| `rpc_timeout` | An RPC caller's own timeout (its `ctx` deadline, in Go; `asyncio.timeout` in Python) elapsed before a correlated reply arrived. | No (in-flight hop) |
| `reply_undeliverable` | An RPC handler produced a reply, but publishing it back to the caller's reply destination failed. | No (in-flight hop) |

**`unregistered_message_type` and `payload_decode_error` supersede cycle-1's
`unsupported_content_type`.** Where a cycle-1 consumer rejected an
unrecognized `content_type` before attempting to interpret `payload` at
all, a cycle-2 consumer instead rejects an unrecognized `message_type`
(`unregistered_message_type`) before ever reaching a handler, and
separately rejects a `payload` that fails to unpack into the type its own
`message_type` claims (`payload_decode_error`) — a distinction cycle-1's
single `content_type` string could never express. **`content_type` and
`unsupported_content_type` are retired** as of this schema; there is no
`content_type` field anywhere in the envelope, and no code should branch on
`failure_reason == "unsupported_content_type"` any more.

## 6. RPC

Request/reply RPC is built entirely on top of the ordinary
publish/consume/dead-letter machinery above — an RPC request is just a
message with `reply_to` and `correlation_id` set, and its reply is just an
ordinary message published back to `reply_to` carrying the same
`correlation_id`.

- **Reply-queue-per-connection.** A caller's publisher maintains exactly
  one exclusive, auto-delete reply queue per underlying connection, created
  lazily on first use and shared across every RPC call made over that
  connection. `correlation_id` disambiguates concurrently in-flight calls;
  a caller's implementation MUST reserve a reply "slot" for a call's
  `correlation_id` *before* publishing the request, so a fast reply can
  never race ahead of slot registration, and MUST make resolving that slot
  a non-blocking operation, so an abandoned/timed-out call can never stall
  the shared reply consumer for every other in-flight call.
- **`ErrorResponse` auto-translate.** If an RPC handler raises/returns an
  error instead of a normal response value, the framework automatically
  publishes a reply whose payload is the envelope artifact's own
  `ErrorResponse` message (`code`, `message`, `details`) rather than the
  caller's expected response type. The caller detects this purely from the
  reply's `payload` type URL — never a separate out-of-band "was this an
  error" flag — and surfaces it as a structured error to application code.
- **`rpc_timeout`** is assigned purely by the caller's own timeout
  mechanism (its `ctx` deadline in Go, `asyncio.timeout` in Python) — there
  is no library-imposed default timeout at any layer.
- **`reply_undeliverable`** is assigned when an RPC handler successfully
  produced a reply (a normal response value or an auto-translated
  `ErrorResponse` alike) but publishing that reply back to the caller's
  `reply_to` destination itself failed. This is treated as an ordinary,
  non-poison, retryable failure of the original request — it escalates
  through the same tiered-retry machinery as any other handler failure,
  it is not itself a terminal/poison condition.

See the root [`README.md`](../README.md)'s RPC section for the concrete Go
API (`bus.Call`, `bus.RegisterRPCHandler`, `bus.AsRPCError`) and
`bus/rpc.go`'s doc comments for the complete, authoritative contract.
