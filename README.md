# message-bus-golang

A small, provider-agnostic Go message bus. Callers depend only on
`bus.Connection`, `bus.Publisher`, and `bus.Consumer` — never on a
broker-specific type — and get identical ack/nack/reject/retry semantics
regardless of which provider adapter is underneath. The wire format is a
protobuf envelope (`messagebus.envelope.v1.Envelope`) defined in the sibling
[`message-bus-contracts`](https://github.com/JinishBhardwaj/message-bus-contracts)
repo's `envelope` module, which this module depends on directly; the
config-key vocabulary is shared byte-for-byte with the companion Python
implementation (`message-bus-python`), so the two can interoperate against
the same broker. See [`docs/envelope.md`](docs/envelope.md) for the slim
prose companion to that contract, and the contracts repo's `envelope.proto`
+ `DESIGN.md` for the field-level source of truth.

Today there is one adapter, `bus/rabbitmq`, built on
[`amqp091-go`](https://github.com/rabbitmq/amqp091-go). Adding a second
provider means writing a new adapter package that self-registers with
`bus/factory` — nothing in `bus` core or `bus/factory` changes (see
[Registration mechanism](#registration-mechanism) below).

## Install

```sh
go get github.com/JinishBhardwaj/message-bus-golang
```

Requires Go 1.23 or later (see `go.mod`). This module depends on the
`envelope` module of `message-bus-contracts`
(`github.com/JinishBhardwaj/message-bus-contracts/envelope`) for the wire
schema; it has zero dependency on that repo's separate `messages` (business
message) module. See that repo's README for the local-dev (`replace`/`pip
-e`) vs. prod/CI (versioned git tag `require`/`pip install git+...@tag`)
consumption story.

## Publishing and consuming: typed helpers over an untyped core

Every message on the wire carries a `message_type` string — the
fully-qualified proto name of whatever business message is boxed inside its
`payload` (a `google.protobuf.Any`). `bus.Publisher`/`bus.Consumer` never
know about that concrete type; `bus.Publish[T]`, `bus.RegisterHandler[T]`,
and a `*bus.HandlerRegistry` are thin generic/reflection helpers layered on
top, so application code almost never touches `bus.Message` directly.

```go
package main

import (
	"context"
	"log"

	"github.com/JinishBhardwaj/message-bus-golang/bus"
	"github.com/JinishBhardwaj/message-bus-golang/bus/rabbitmq"

	messagesv1 "github.com/JinishBhardwaj/message-bus-contracts/messages/gen/go/messagebus/messages/v1"
)

func main() {
	ctx := context.Background()

	conn, pub, con := rabbitmq.New(rabbitmq.Config{
		URL: "amqp://guest:guest@localhost:5672/",
	})
	if err := conn.Connect(ctx); err != nil {
		log.Fatal(err)
	}
	defer conn.Close(ctx)

	// Publish a typed message. bus.Publish[T] mints Message.ID/CreatedAt,
	// derives MessageType from T's own proto descriptor, and Any-packs T
	// into Message.Payload -- there is no manual envelope construction.
	err := bus.Publish(ctx, pub, "orders.created", &messagesv1.PingRequest{
		Message: "hello",
	})
	if err != nil {
		log.Fatal(err)
	}

	// Register a typed handler on a registry, then Consume one or more
	// sources against it. RegisterHandler[T] derives the same MessageType
	// FQN Publish[T] used, so the two always agree without either side
	// hardcoding a string.
	registry := bus.NewHandlerRegistry()
	err = bus.RegisterHandler(registry, func(ctx context.Context, req *messagesv1.PingRequest) error {
		log.Printf("received: %s", req.GetMessage())
		return nil // Ack. Return an error for Nack, or bus.Reject(reason, err) for Reject.
	})
	if err != nil {
		log.Fatal(err)
	}

	// Consume subscribes to every source in sources at once, dispatching
	// each delivery to whichever handler `registry` has registered for its
	// MessageType -- one Consume call, several sources, one shared registry.
	// Blocks until ctx is cancelled or an unrecoverable error occurs.
	err = con.Consume(ctx, []string{"orders.created"}, registry, bus.WithMaxRetries(5))
	if err != nil {
		log.Fatal(err)
	}
}
```

`rabbitmq.New` only constructs values — it never dials the broker, so it
never fails and returns no error. `conn.Connect` must be called before
`Publish`/`Consume` will succeed.

### Multi-queue `Consume`

`bus.Consumer.Consume(ctx, sources []string, registry *bus.HandlerRegistry, opts ...bus.ConsumeOption)`
subscribes to every source in `sources` at once; a single shared `registry`
dispatches every delivery, regardless of which source it arrived on, purely
by that message's `MessageType`. This replaces cycle-1's one-source,
one-`Handler`-per-call shape: a service that owns several message types
across several queues registers all of its handlers once and makes one
`Consume` call, instead of one goroutine per source each with its own
`Handler` switch statement.

If `registry` has no handler registered for a delivered message's
`MessageType`, the delivery is Rejected directly with `failure_reason`
`"unregistered_message_type"` — a `Handler` is never invoked for it. See
[Delivery semantics](#delivery-semantics) below and
[`bus/doc.go`](bus/doc.go) for the full contract.

### Untyped registration (advanced / non-generic callers)

`RegisterHandler[T]`/`Publish[T]` are convenience wrappers around
`*bus.HandlerRegistry.Register(messageType string, handler bus.Handler)` and
`bus.Publisher.Publish(ctx, destination, bus.Message{...})` directly. Most
application code should prefer the typed helpers above; the untyped seam
exists so a caller that already has a raw `message_type` string and a
pre-decoded `*anypb.Any` (e.g. generic middleware, or a caller not built
around one specific proto type per handler) can still participate without
going through a generic type parameter.

## RPC: `Call` / `RegisterRPCHandler`

On top of `Publisher`/`Consumer`/`HandlerRegistry`, `bus` provides a
generic, provider-agnostic request/reply layer with zero broker-specific
knowledge in `bus` core itself — the reply-queue mechanics live entirely in
the adapter (`bus/rabbitmq/reply.go`).

```go
// Caller side.
resp, err := bus.Call[*messagesv1.PingRequest, *messagesv1.PongResponse](
	ctx, pub, "svc.ping", &messagesv1.PingRequest{Message: "hello"},
)
if err != nil {
	if errResp, ok := bus.AsRPCError(err); ok {
		log.Printf("handler returned an error: code=%s message=%s", errResp.GetCode(), errResp.GetMessage())
	}
	log.Fatal(err)
}
log.Println(resp.GetMessage())

// Responder side.
registry := bus.NewHandlerRegistry()
err = bus.RegisterRPCHandler(registry, func(ctx context.Context, req *messagesv1.PingRequest) (*messagesv1.PongResponse, error) {
	return &messagesv1.PongResponse{Message: req.GetMessage()}, nil
}, pub) // pub must additionally implement bus.ReplyPublisher; *rabbitmq.Publisher does.
```

Key points (see [`bus/rpc.go`](bus/rpc.go) for the full contract):

- **Reply-queue-per-connection.** `pub` (an `*rabbitmq.Publisher`) shares
  exactly one exclusive, auto-delete reply queue per underlying connection,
  lazily created on first use and reused across every `Call` made by any
  `*Publisher` on that connection. `CorrelationID` disambiguates concurrent
  in-flight calls; each gets its own size-1 buffered reply-slot channel so
  an abandoned/timed-out call can never stall the shared reply consumer.
- **Timeout is purely the caller's `ctx`.** `Call` takes no timeout
  parameter and applies no library default — bound it with
  `context.WithTimeout`/`WithDeadline` as usual. If the reply never arrives
  before `ctx` is done, `Call` returns an `*bus.RPCTimeoutError`
  (`failure_reason` `"rpc_timeout"`).
- **`ErrorResponse` auto-translate.** If an RPC handler returns a non-nil
  error, the framework automatically publishes an
  `*envelopev1.ErrorResponse` reply (`Code`/`Message`/`Details`) instead of
  a `TResp` value — application code never constructs one by hand in the
  common path. A handler MAY return `*bus.RPCHandlerError{Code, Message,
  Details}` to control that reply precisely; any other error type falls
  back to its reflected type name as `Code`. `Call` detects this purely by
  the reply's `Any` type URL and returns it as an `*bus.RPCError`; use
  `bus.AsRPCError(err)` to recover it.
- **`reply_undeliverable`.** If an RPC handler produced a reply but
  publishing it back to the caller's reply queue itself failed, that is a
  plain (non-poison) error carrying `failure_reason` `"reply_undeliverable"`
  — it is retried like any other transient handler failure, not
  dead-lettered directly.

## Config keys

These are the single source of truth for the RabbitMQ adapter's
configuration, and are identical — same names, same meaning, same
defaults — across both wire-up paths below and across the Python
implementation. The two paths differ only in *type*: the direct constructor
(`rabbitmq.New`) uses a typed `rabbitmq.Config` (Go types, e.g.
`[]time.Duration`); the `bus/factory` path uses the plain-data
`map[string]any` keys below (milliseconds as plain numbers), so a parsed
YAML/JSON/env-derived config document means the same thing regardless of
which path or which language reads it.

| Factory option key   | `rabbitmq.Config` field | Type (factory)        | Required | Default |
|-----------------------|-------------------------|------------------------|----------|---------|
| `url`                 | `URL`                   | string                 | **yes**  | — |
| `retry_ttls_ms`       | `RetryTTLs`             | ordered list of numbers (ms) | no | `[300000, 3600000, 21600000]` (5m, 1h, 6h — `rabbitmq.DefaultRetryStageTTLs`) |
| `reconnect_delay_ms`  | `ReconnectDelay`        | number (ms)            | no       | `2000` (`rabbitmq.DefaultReconnectDelay`, 2s) |
| `prefetch`            | `Prefetch`              | number                 | no       | `16` (`rabbitmq.DefaultPrefetch`) |

Notes:

- `url` is the only required key; a missing or non-string `url` is a
  descriptive error from `factory.New`, never a panic.
- `retry_ttls_ms` is an **ordered list**, one entry per tiered-retry stage
  (index 0 == stage 1's TTL, escalating from there) — see
  [Delivery semantics](#delivery-semantics) below for what a "stage" is.
  `len(retry_ttls_ms)` (after defaulting) is this source's number of retry
  stages, which MUST equal the `MaxRetries` a `Consume` call for that source
  uses (`bus.WithMaxRetries`), or the retry-budget check and the tiered
  topology will disagree about when a message is terminally exhausted.
- `retry_ttls_ms`/`reconnect_delay_ms` are milliseconds as plain JSON
  numbers (`int`, `int64`, or `float64`); the factory converts them to
  `time.Duration` internally.
- `retry_ttls_ms` in particular is a wire-topology parameter, not just a
  local tuning knob: every process that might declare a given source's
  topology first must agree on the same ordered list — both its values
  **and** its length — or RabbitMQ will reject (re)declaration with a `406
  PRECONDITION_FAILED` channel error. Leave it at the default unless you
  have a specific cross-deployment reason not to.
- Unrecognized keys in `Options` are ignored, not errors, so one shared
  config document may carry keys meant for other providers alongside
  `"rabbitmq"`.
- `rabbitmq.Config.Logger` (an `*slog.Logger`) has no factory-options
  equivalent — it has no plain-data representation. A factory-built
  instance always logs via `slog.Default()`; use the direct constructor if
  you need a custom logger.
- This table, the adapter's exchange/queue naming, and its dead-letter
  mapping are documented in full on `bus/rabbitmq/register.go`'s and
  `bus/rabbitmq/doc.go`'s doc comments — treat this README as a summary,
  those files as canonical.

## Two ways to wire it up

Both paths return the same three interfaces — `bus.Connection`,
`bus.Publisher`, `bus.Consumer` — so calling code never needs to know which
path constructed them.

### 1. Direct typed constructor (compile-time typed, code-first)

Import `bus/rabbitmq` directly and call `rabbitmq.New` with a typed
`rabbitmq.Config`, as in the example above. This is the right choice when
the provider is a compile-time decision baked into the binary and you want
full IDE/compiler support on every config field.

### 2. Config-driven factory (plain-data, YAML/env-friendly)

Import `bus/factory` plus a blank import of the provider adapter you want
linked into the binary, and build from a `factory.ProviderConfig` whose
`Options` is a `map[string]any` — exactly what decoding a JSON/YAML document
produces, with no provider-specific decoding step. This is the right choice
when the provider name and its settings come from an external config file
or environment rather than being known at compile time.

```go
package main

import (
	"context"
	"log"

	"github.com/JinishBhardwaj/message-bus-golang/bus/factory"

	// Blank import: bus/rabbitmq's init() self-registers "rabbitmq" into
	// factory.Default. Nothing else in this file references the package
	// directly.
	_ "github.com/JinishBhardwaj/message-bus-golang/bus/rabbitmq"
)

func main() {
	ctx := context.Background()

	conn, pub, con, err := factory.New(factory.ProviderConfig{
		Provider: "rabbitmq",
		Options: map[string]any{
			"url":                "amqp://guest:guest@localhost:5672/",
			"retry_ttls_ms":      []any{300000, 3600000, 21600000},
			"reconnect_delay_ms": 2000,
			"prefetch":           16,
		},
	})
	if err != nil {
		log.Fatal(err) // e.g. *factory.UnknownProviderError if "rabbitmq" was never registered.
	}

	if err := conn.Connect(ctx); err != nil {
		log.Fatal(err)
	}
	defer conn.Close(ctx)

	_ = pub
	_ = con
	// bus.Publish(...) / con.Consume(...) exactly as in the direct-constructor example.
}
```

`factory.New` (a thin wrapper over the process-wide `factory.Default`
registry) resolves `Provider` against every `Builder` some adapter package
registered, and hands `Options` through to it entirely opaquely — the
factory package itself never reads, types, or validates a single key inside
`Options`. Unknown providers return a `*factory.UnknownProviderError`
(check with `factory.IsUnknownProvider`), never a panic.

## Registration mechanism

There are two ways to make a provider resolvable by `factory.New`, and both
end up calling the same `factory.Register` / `Registry.Register`:

- **Explicit `factory.Register(...)` call** — the cross-language-consistent
  path. Some composition-root code calls `factory.Register("rabbitmq", builder)`
  itself, typically with a closure that adapts a provider's own constructor
  (e.g. `rabbitmq.New`) to the `factory.Builder` signature. This is the
  pattern to describe to a non-Go binding: "provider name string in, an
  opaque options map in, a connection/publisher/consumer triple out."

- **Go's additional `database/sql`-style import-side-effect registration**
  — `bus/rabbitmq` also self-registers via an `init()` function
  (`bus/rabbitmq/register.go`) that calls `factory.Register("rabbitmq", build)`
  for you. A caller therefore only needs to import the package — even with
  a blank import, `_ "github.com/JinishBhardwaj/message-bus-golang/bus/rabbitmq"`,
  as in the factory example above — for `"rabbitmq"` to resolve. This
  mirrors the same pattern `database/sql` drivers and `image/*` decoders
  use in the standard library, and is the RECOMMENDED default for any new
  adapter added to this repository.

Adding a second provider (e.g. `"kafka"`) is exactly one change: a new
adapter package that calls `factory.Register` from its own `init()` (or
relies on a composition root doing so explicitly). Nothing in
`bus/factory` or `bus` core is ever edited to accommodate it — see the
`bus/factory` package doc comment for the full Open/Closed argument.

## Delivery semantics

The full, canonical, provider-agnostic ack/nack/reject/retry contract lives
in the `bus` package's doc comment — **[`bus/doc.go`](bus/doc.go)** — and
every Consumer implementation, in this language or any other binding of
this bus, must honor it identically. Summary:

- **Three outcomes**, determined entirely by what a `Handler` returns:
  - **Ack** — `nil` error. Permanently and irrevocably removed; never
    redelivered.
  - **Nack** — any non-nil, non-`Reject` error. A transient failure: the
    provider's own *native* dead-letter mechanism (never an app-level
    requeue loop) retries it, creating/incrementing `Message.DeadLetter` on
    every cycle.
  - **Reject** — an error for which `bus.IsReject(err)` is true (via
    `bus.Reject(reason, err)`), or a message determined to be poison before
    the `Handler` ever ran (envelope decode failure, no handler registered
    for the message's `MessageType`, or retry budget exhausted). Permanent
    failure: routed to the provider's dead-letter/parking mechanism, never
    silently dropped, never redelivered to a `Handler` again.
- **Interruption is NOT a dead-letter event.** A `Handler` that never
  returns — ctx cancellation, graceful shutdown, or a connection drop while
  it was still running — leaves the delivery simply unacked; the provider's
  own unacked-delivery redelivery mechanics take over. This does **not**
  increment `Message.DeadLetter.RetryCount` or create a `DeadLetter` that
  didn't already exist. Only a `Handler` that ran to completion and
  returned a non-nil, non-Reject error is a Nack.
- **Tiered, escalating retry.** Each source has *N* ordered retry stages
  (`Config.RetryTTLs`/`retry_ttls_ms`, default 3: 5m → 1h → 6h). A Nack
  escalates the message to the next stage's retry queue; when that stage's
  TTL expires, RabbitMQ's own native dead-lettering bounces it back to the
  main queue for redelivery. `Message.DeadLetter.RetryStage`/`MaxRetryStages`
  tell a `Handler` which stage a redelivered message is currently at. See
  [`docs/envelope.md`](docs/envelope.md) for the full topology description.
- **Retry budget.** Every delivery is checked, before the `Handler` is ever
  invoked, against `ConsumeOptions.MaxRetries` (`bus.DefaultMaxRetries` is
  5, override with `bus.WithMaxRetries`) using the message's
  provider-surfaced `Message.DeadLetter.RetryCount` (nil `DeadLetter` counts
  as 0). Once `RetryCount >= MaxRetries`, the message is Rejected directly
  with `failure_reason` `"max_retries_exceeded"` and parked — the `Handler`
  is never called for that delivery. `MaxRetries` should equal the number
  of configured retry stages for the topology and the retry budget to agree
  on when a message is terminally exhausted.

`bus/doc.go` covers this in full (poison-message rules, the retry-budget
math, and exactly how `RetryCount`/`DeadLetter` are populated). The wire
shape those fields take on the envelope — not the delivery lifecycle — is
defined separately in **[`docs/envelope.md`](docs/envelope.md)** and, at the
field level, in `message-bus-contracts`' `envelope.proto`/`DESIGN.md`.

## Pub/sub ordering: publish-time auto-declare closes the race

**A message published before any queue is bound to its destination is
silently dropped by the broker** — this is inherent to how a topic exchange
works, not specific to this bus. As of this cycle, though, both
`Consumer.Consume` (on first call for a source) *and* `Publisher.Publish`
(the first time it publishes to a given destination) idempotently declare
that destination's full topology (main queue, retry-stage queues, parking
queue, and their bindings) before doing anything else — see
`bus/rabbitmq/publisher.go` and `bus/rabbitmq/topology.go`'s
`DeclareSourceTopology`. In practice this means a `Publish` call that races
ahead of any consumer's own `Consume` call for that destination no longer
loses the message: the publisher's own auto-declare ensures a durable queue
already exists to catch it.

Practical implications:

- You do **not** need to sequence "consumer subscribes first, then
  publisher publishes" purely to avoid message loss any more — either side
  declares the topology, whichever gets there first.
- Once a source's topology has been declared once, it persists in the
  broker (durable queues), so repeated declares by either side are cheap
  idempotent no-ops.
- **The one thing that still requires cross-process agreement:** if
  `Config.RetryTTLs`/`retry_ttls_ms` differs between whichever processes
  might declare a given source's topology, the *first* declaration wins and
  every subsequent declaration with different arguments fails with a `406
  PRECONDITION_FAILED` channel error (AMQP queue arguments are fixed at
  declare time). Keep this value consistent across every process that
  shares a source, in every language.
- This is symmetric across languages: the same rules apply whether the
  publisher/consumer pairing is Go/Go, Python/Python, or Go/Python.

## Development

```sh
go build ./...
go vet ./...
go test ./...
```
