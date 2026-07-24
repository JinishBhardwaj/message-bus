#!/usr/bin/env python3
"""Helper CLI for the cross-language round-trip test harness (cycle 2 /
XRT-PY-HELPER).

A Go test driver (``test-harness/roundtrip_test.go``, GO-RABBIT-REBUILD)
shells out to ``python3 python_helper.py <subcommand> <args...>`` to prove
Go and Python produce/consume wire-compatible protobuf envelopes over a
real RabbitMQ broker. This script is the PYTHON WORKER side of that
harness -- it is NOT part of the ``messagebus`` runtime library (that lives
in the sibling ``message-bus-python`` repo, ``src/messagebus/``) and is
never imported by it; it is a standalone application that composes that
library's current, public, cycle-2 API.

--------------------------------------------------------------------------
sys.path wiring / the A1 boundary (business messages vs. bus runtime)
--------------------------------------------------------------------------

``messagebus`` (the bus runtime) depends on the envelope contract only,
never on any business-messages distribution -- the generated
``messagebus.messages.v1`` package (this harness's one sample business
type, ``PingRequest``/``PongResponse``) is deliberately NOT installed into
``message-bus-python``'s own ``.venv``. This script is the application
layer, which MAY use business types, so it adds that generated tree to
``sys.path`` itself rather than requiring it as a library dependency:

* ``message-bus-python/src`` -- the runtime library itself
  (``messagebus.rabbitmq``/``messagebus.registry``/``messagebus.typed``/
  ``messagebus.rpc``/...). Already provided automatically by
  ``message-bus-python/.venv``'s own editable-install ``.pth`` file (as is
  ``message-bus-contracts/envelope/gen/python``, contributing
  ``messagebus.envelope.v1``) when this script is run with THAT venv's
  interpreter (``message-bus-python/.venv/bin/python3``, per this task's
  brief). This ``sys.path.insert`` is kept anyway, belt-and-suspenders,
  mirroring this script's own cycle-1 predecessor, so the script still
  works if ever invoked with a bare/different Python 3.12 interpreter that
  hasn't activated that venv.
* ``message-bus-contracts/messages/gen/python`` -- the generated
  ``messagebus.messages.v1`` package (``PingRequest``/``PongResponse``).
  This one is NOT installed anywhere by either venv (that is the A1
  boundary this comment is about) -- this script is the only place that
  needs to add it, and it does so exactly the same way as the line above.

Both contributions merge into the SAME top-level ``messagebus`` name via
``messagebus/__init__.py``'s own ``pkgutil.extend_path(__path__, __name__)``
call (see that module's docstring, "Coexistence with the
messagebus.envelope.v1 namespace-package contribution"): ``messagebus``
itself is a regular package (this repo's ``src/messagebus/__init__.py``),
while ``messagebus/envelope/v1`` and ``messagebus/messages/v1`` are both
implicit PEP 420 namespace-package portions (no ``__init__.py`` of their
own) contributed from sibling ``sys.path`` entries. As long as all three
directories are on ``sys.path`` before ``import messagebus...`` happens,
``import messagebus.rabbitmq`` and ``import messagebus.messages.v1.ping_pb2``
both work side by side in the same process -- verified directly (see this
task's report) via:

    .venv/bin/python -c "
    import sys
    sys.path.insert(0, '<messages gen dir>')
    import messagebus.rabbitmq
    import messagebus.messages.v1.ping_pb2 as ping_pb2
    print('dual import OK', ping_pb2.PingRequest, ping_pb2.PongResponse)
    "

--------------------------------------------------------------------------
CLI contract
--------------------------------------------------------------------------

Usage::

    python3 python_helper.py publish-ping <routing_key> <text>
    python3 python_helper.py consume-ping <queue> <timeout_s> [fail_count]
    python3 python_helper.py consume-unregistered <queue> <timeout_s>
    python3 python_helper.py rpc-serve-ping <queue> <timeout_s>
    python3 python_helper.py rpc-call-ping <destination> <text> <timeout_s>
    python3 python_helper.py rpc-serve-error <queue> <timeout_s>

``fail_count`` for ``consume-ping``:

* ``0`` (default) -- succeed on first delivery.
* positive ``N`` -- fail the first ``N`` deliveries, then succeed.
* ``-1`` -- ALWAYS fail (exercises ``max_retries`` -> terminal parking).

Every subcommand prints AT MOST one line of JSON to stdout on success (the
Go driver parses stdout as JSON) and logs everything else to stderr; a
non-zero exit code means failure. See each ``cmd_*`` function below for its
exact stdout shape.

--------------------------------------------------------------------------
Retry-stage TTL overrides (env vars)
--------------------------------------------------------------------------

``messagebus.rabbitmq``'s tiered-retry topology defaults to genuinely long
per-stage TTLs (``DEFAULT_RETRY_STAGE_TTLS`` = 5 minutes / 1 hour / 6
hours -- see ``messagebus.rabbitmq.topology``), which is far too slow for
an automated ``consume-ping`` run with ``fail_count > 0`` (each simulated
failure waits out that stage's full TTL before the next redelivery) or
``fail_count == -1`` (which additionally waits out every stage before
hitting ``max_retries_exceeded``). Since every process that might declare a
given source's topology FIRST must agree on the same ordered TTL list (see
``Config.retry_ttls``'s docstring -- a mismatch is a hard 406
PRECONDITION_FAILED channel error, not a soft one), this script exposes
that knob as an environment variable rather than hardcoding a short value
here unilaterally, so an orchestrator running both language drivers against
the same broker can configure a short, MATCHING TTL list on both sides:

* ``MSGBUS_XRT_URL`` -- AMQP URL. Defaults to
  ``amqp://guest:guest@localhost:5672/``.
* ``MSGBUS_XRT_RETRY_TTLS_MS`` -- comma-separated list of per-stage TTLs,
  in milliseconds (e.g. ``"200,200,200"``). Unset/empty means "use
  ``Config``'s own default" (``DEFAULT_RETRY_STAGE_TTLS``).
* ``MSGBUS_XRT_MAX_RETRIES`` -- overrides the ``max_retries`` this script
  passes to every ``Consumer.consume`` call. Unset/empty means "use
  ``len(resolved_config.retry_ttls)``" -- i.e. automatically kept in sync
  with whatever ``MSGBUS_XRT_RETRY_TTLS_MS`` resolves to, per
  ``messagebus.rabbitmq.consumer``'s own documented requirement that the
  two agree.

See this task's report for why this matters in practice.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

# --------------------------------------------------------------------------
# sys.path wiring -- see this module's docstring, "sys.path wiring / the A1
# boundary" section, for the full rationale. MUST happen before any
# `messagebus...` import below.
# --------------------------------------------------------------------------

_PYTHON_BUS_REPO = Path(__file__).resolve().parent.parent.parent / "message-bus-python"
sys.path.insert(0, str(_PYTHON_BUS_REPO / "src"))

_CONTRACTS_REPO = Path(__file__).resolve().parent.parent.parent / "message-bus-contracts"
sys.path.insert(0, str(_CONTRACTS_REPO / "messages" / "gen" / "python"))

from google.protobuf.timestamp_pb2 import Timestamp  # noqa: E402
from messagebus.message import Message  # noqa: E402
from messagebus.messages.v1 import ping_pb2  # noqa: E402
from messagebus.rabbitmq import (  # noqa: E402
    Config,
    RabbitMQConnection,
    RabbitMQConsumer,
    RabbitMQPublisher,
    create_connection,
    create_consumer,
    create_publisher,
)
from messagebus.rabbitmq.topology import (  # noqa: E402
    declare_fixed_topology,
    declare_source_topology,
    parking_queue_name,
)
from messagebus.registry import Handler  # noqa: E402
from messagebus.rpc import call, register_rpc_handler  # noqa: E402
from messagebus.typed import Registry as TypedRegistry  # noqa: E402
from messagebus.typed import publish as typed_publish  # noqa: E402
from messagebus.typed import register as typed_register  # noqa: E402

# --------------------------------------------------------------------------
# Small helpers
# --------------------------------------------------------------------------


def eprint(message: str) -> None:
    """Log to stderr -- stdout is reserved for exactly one JSON result line
    per subcommand (see this module's docstring)."""
    print(message, file=sys.stderr)


def _format_timestamp(dt: datetime) -> str:
    """Format a timestamp to ISO-8601 with millisecond precision and a
    literal ``Z`` suffix, matching this harness's cycle-1 predecessor's
    convention (kept for readability of the Go driver's own logs/asserts)."""
    dt_utc = dt.astimezone(UTC) if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    millis = dt_utc.microsecond // 1000
    return dt_utc.strftime("%Y-%m-%dT%H:%M:%S") + f".{millis:03d}Z"


def _retry_ttls_override() -> tuple[timedelta, ...] | None:
    """Parse ``MSGBUS_XRT_RETRY_TTLS_MS`` (see this module's docstring),
    or ``None`` if unset/empty (meaning "use Config's own default")."""
    raw = os.environ.get("MSGBUS_XRT_RETRY_TTLS_MS", "").strip()
    if not raw:
        return None
    return tuple(timedelta(milliseconds=float(part)) for part in raw.split(",") if part.strip())


def _config() -> Config:
    url = os.environ.get("MSGBUS_XRT_URL", "amqp://guest:guest@localhost:5672/")
    return Config(url=url, retry_ttls=_retry_ttls_override())


def _max_retries(config: Config) -> int:
    """The ``max_retries`` this script passes to every ``consume`` call --
    see this module's docstring, "Retry-stage TTL overrides"."""
    override = os.environ.get("MSGBUS_XRT_MAX_RETRIES", "").strip()
    if override:
        return int(override)
    resolved = config.with_defaults()
    assert resolved.retry_ttls is not None  # with_defaults() guarantees this
    return len(resolved.retry_ttls)


async def _connect() -> tuple[Config, RabbitMQConnection, RabbitMQPublisher, RabbitMQConsumer]:
    """Build and connect the ``(Config, Connection, Publisher, Consumer)``
    quadruple every subcommand starts from. Equivalent to the Go driver's
    own per-test connection setup."""
    config = _config()
    connection = await create_connection(config)
    publisher = create_publisher(connection, config)
    consumer = create_consumer(connection, config)
    return config, connection, publisher, consumer


# _REPLY_GRACE_SECONDS is a short, best-effort grace period this script
# waits after observing its own RPC handler has run (success or raised)
# before tearing the connection down. messagebus.rpc's own
# register_rpc_handler auto-translation (_RPCHandlerAdapter, both the
# success-value-packing path and the raised-exception ErrorResponse path)
# still needs to `await self._publisher.publish_reply(...)` AFTER the
# wrapped handler itself returns/raises -- there is no public hook this
# script can await for "the reply has definitely been published" short of
# this. This is a harness-only pragmatic accommodation; it changes nothing
# about the library's own behavior/contract.
_REPLY_GRACE_SECONDS = 0.5


class _CapturingRegistry:
    """Wraps a ``messagebus.typed.Registry``, additionally capturing the raw
    envelope ``Message`` of the most recent delivery dispatched through it
    (``id``/``message_type``/``dead_letter``) -- information a
    ``messagebus.typed.TypedHandler`` never sees (it only ever receives the
    already-unpacked business message, by design; see that module's
    docstring). Satisfies ``messagebus.registry.HandlerRegistry``
    structurally, so it can be passed to ``Consumer.consume`` directly, in
    place of the inner ``Registry`` it wraps.

    This is a harness-only composition on top of the library's public,
    unchanged seam -- it does not reach into any private attribute of
    ``messagebus.typed``/``messagebus.registry``.
    """

    def __init__(self, inner: TypedRegistry) -> None:
        self._inner = inner
        self.last_message: Message | None = None

    def handler_for(self, message_type: str) -> Handler | None:
        handler = self._inner.handler_for(message_type)
        if handler is None:
            return None

        async def _capture(msg: Message) -> None:
            self.last_message = msg
            await handler(msg)

        return _capture


class _CountingUnregisteredRegistry:
    """A ``messagebus.registry.HandlerRegistry`` that registers no handler
    for any ``message_type``, counting every ``handler_for`` lookup.

    ``messagebus.rabbitmq.consumer.RabbitMQConsumer._handle_delivery`` calls
    ``registry.handler_for(msg.message_type)`` exactly once per delivery
    that reaches dispatch (i.e. is still under its retry budget) -- so this
    counter is a direct, accurate measurement of how many times a message
    was actually delivered to the main queue before this adapter's
    dispatch-time poison rule (``messagebus.consumer`` Section 3, case 2)
    terminally parked it, proving that outcome is BOUNDED rather than an
    unbounded native requeue.
    """

    def __init__(self) -> None:
        self.lookups = 0

    def handler_for(self, message_type: str) -> Handler | None:
        self.lookups += 1
        return None


# --------------------------------------------------------------------------
# (1) publish-ping <routing_key> <text>
# --------------------------------------------------------------------------


async def cmd_publish_ping(routing_key: str, text: str) -> None:
    config, connection, publisher, _consumer = await _connect()
    try:
        # Belt-and-suspenders: explicitly (idempotently) declare this
        # source's full topology up front, even though
        # RabbitMQPublisher.publish already auto-declares it on the first
        # publish to a given destination (the cycle-2 "publish-auto-declare
        # race fix" -- see messagebus.rabbitmq.topology's module docstring).
        channel = await connection.channel(publisher_confirms=True)
        try:
            await declare_fixed_topology(channel)
            resolved = config.with_defaults()
            assert resolved.retry_ttls is not None
            await declare_source_topology(channel, routing_key, resolved.retry_ttls)
        finally:
            await channel.close()

        request = ping_pb2.PingRequest(message=text)
        eprint(f"[PUBLISH-PING] publishing PingRequest(message={text!r}) to {routing_key!r}")
        await typed_publish(publisher, routing_key, request)
        eprint("[PUBLISH-PING] published successfully")
    finally:
        await publisher.close()
        await connection.close()


# --------------------------------------------------------------------------
# (2) consume-ping <queue> <timeout_s> [fail_count]
# --------------------------------------------------------------------------


async def cmd_consume_ping(queue: str, timeout_s: float, fail_count: int) -> dict[str, Any]:
    config, connection, _publisher, consumer = await _connect()
    max_retries = _max_retries(config)
    always_fail = fail_count < 0

    invocations = 0
    succeeded = asyncio.Event()
    typed_registry = TypedRegistry()

    async def handler(request: ping_pb2.PingRequest) -> None:
        nonlocal invocations
        if always_fail:
            invocations += 1
            eprint(
                f"[CONSUME-PING] handler failing deliberately "
                f"(always-fail mode, delivery #{invocations})"
            )
            raise RuntimeError("deliberate handler failure for max_retries testing")
        if invocations < fail_count:
            invocations += 1
            eprint(
                f"[CONSUME-PING] handler failing deliberately (attempt {invocations}/{fail_count})"
            )
            raise RuntimeError("deliberate handler failure for testing")
        invocations += 1
        eprint("[CONSUME-PING] handler succeeded")
        succeeded.set()

    typed_register(typed_registry, ping_pb2.PingRequest, handler)
    capturing = _CapturingRegistry(typed_registry)

    consume_task = asyncio.create_task(
        consumer.consume([queue], capturing, max_retries=max_retries)
    )
    timed_out = False
    try:
        await asyncio.wait_for(succeeded.wait(), timeout=timeout_s)
    except TimeoutError:
        timed_out = True
    finally:
        await consumer.close()
        await consume_task

    await connection.close()

    if always_fail:
        if not timed_out:
            eprint("[CONSUME-PING] warning: handler succeeded unexpectedly in always-fail mode")
        return {"status": "always_failed", "handler_invocations": invocations}

    if timed_out:
        raise RuntimeError(
            f"consume-ping: no message succeeded within {timeout_s}s "
            f"(handler invoked {invocations} times)"
        )

    msg = capturing.last_message
    if msg is None:
        raise RuntimeError("consume-ping: handler succeeded but captured no message (bug)")

    payload = ping_pb2.PingRequest()
    if not msg.payload.Unpack(payload):
        raise RuntimeError("consume-ping: could not unpack captured payload as PingRequest")

    retry_count = msg.dead_letter.retry_count if msg.dead_letter is not None else 0
    failure_reason = msg.dead_letter.failure_reason if msg.dead_letter is not None else ""

    return {
        "id": msg.id,
        "message_type": msg.message_type,
        "payload": {"message": payload.message},
        "retry_count": retry_count,
        "failure_reason": failure_reason,
    }


# --------------------------------------------------------------------------
# (3) consume-unregistered <queue> <timeout_s>
# --------------------------------------------------------------------------


async def cmd_consume_unregistered(queue: str, timeout_s: float) -> dict[str, Any]:
    config, connection, _publisher, _consumer = await _connect()
    max_retries = _max_retries(config)

    main_registry = _CountingUnregisteredRegistry()
    parking_registry = TypedRegistry()
    poisoned = asyncio.Event()

    async def parking_handler(request: ping_pb2.PingRequest) -> None:
        eprint(
            f"[CONSUME-UNREGISTERED] observed poisoned message on parking queue "
            f"(message={request.message!r})"
        )
        poisoned.set()

    typed_register(parking_registry, ping_pb2.PingRequest, parking_handler)

    # Two separate Consumer instances sharing one connection: the message
    # under test on `queue` is dispatched against an intentionally-empty
    # registry (main_registry), so messagebus.consumer's Section 3 case 2
    # ("dispatch-time poison": message_type has no registered handler) is
    # what terminally parks it -- never a handler this script itself
    # registered. A SECOND consumer, with its OWN registry that DOES know
    # about PingRequest, observes the parking queue (just another source,
    # per messagebus.consumer's own "Dead-letter surfacing" section) to
    # prove the message actually arrived there rather than merely "stopped
    # being delivered to `queue`" for some other, unproven reason.
    main_consumer = create_consumer(connection, config)
    parking_consumer = create_consumer(connection, config)
    parking_source = parking_queue_name(queue)

    main_task = asyncio.create_task(
        main_consumer.consume([queue], main_registry, max_retries=max_retries)
    )
    parking_task = asyncio.create_task(
        parking_consumer.consume([parking_source], parking_registry, max_retries=max_retries)
    )

    timed_out = False
    try:
        await asyncio.wait_for(poisoned.wait(), timeout=timeout_s)
    except TimeoutError:
        timed_out = True
    finally:
        await main_consumer.close()
        await parking_consumer.close()
        await asyncio.gather(main_task, parking_task)

    await connection.close()

    if timed_out:
        return {"status": "timeout", "deliveries": main_registry.lookups}
    return {"status": "poisoned", "deliveries": main_registry.lookups}


# --------------------------------------------------------------------------
# (4) rpc-serve-ping <queue> <timeout_s>
# --------------------------------------------------------------------------


async def cmd_rpc_serve_ping(queue: str, timeout_s: float) -> None:
    config, connection, publisher, consumer = await _connect()
    max_retries = _max_retries(config)

    registry = TypedRegistry()
    served = asyncio.Event()

    async def handler(request: ping_pb2.PingRequest) -> ping_pb2.PongResponse:
        eprint(f"[RPC-SERVE-PING] handling PingRequest(message={request.message!r})")
        received_at = Timestamp()
        received_at.FromDatetime(datetime.now(UTC))
        response = ping_pb2.PongResponse(message=request.message, received_at=received_at)
        served.set()
        return response

    register_rpc_handler(registry, ping_pb2.PingRequest, handler, publisher)

    # Blocks (this whole process's only observable action is its eventual
    # exit) until Consumer.consume has actually declared this source's
    # topology and registered its AMQP consumer -- see this module's
    # docstring and this task's report for why no additional readiness
    # signal is needed on top of that: RabbitMQPublisher.publish's own
    # publish-time auto-declare (messagebus.rabbitmq.topology) already
    # closes the "a call() races ahead of this responder's own declare" gap
    # from the other side.
    consume_task = asyncio.create_task(
        consumer.consume([queue], registry, max_retries=max_retries)
    )
    try:
        await asyncio.wait_for(served.wait(), timeout=timeout_s)
        # See _REPLY_GRACE_SECONDS.
        await asyncio.sleep(_REPLY_GRACE_SECONDS)
    finally:
        await consumer.close()
        await consume_task
        await publisher.close()
        await connection.close()

    eprint("[RPC-SERVE-PING] served one request")


# --------------------------------------------------------------------------
# (5) rpc-call-ping <destination> <text> <timeout_s>
# --------------------------------------------------------------------------


async def cmd_rpc_call_ping(destination: str, text: str, timeout_s: float) -> dict[str, Any]:
    config, connection, publisher, _consumer = await _connect()
    try:
        request = ping_pb2.PingRequest(message=text)
        eprint(f"[RPC-CALL-PING] calling {destination!r} with message={text!r}")
        async with asyncio.timeout(timeout_s):
            response = await call(publisher, destination, request, ping_pb2.PongResponse)
        eprint(f"[RPC-CALL-PING] received PongResponse(message={response.message!r})")
    finally:
        await publisher.close()
        await connection.close()

    return {
        "message": response.message,
        "received_at": _format_timestamp(response.received_at.ToDatetime(tzinfo=UTC)),
    }


# --------------------------------------------------------------------------
# (6) rpc-serve-error <queue> <timeout_s>
# --------------------------------------------------------------------------


async def cmd_rpc_serve_error(queue: str, timeout_s: float) -> None:
    config, connection, publisher, consumer = await _connect()
    max_retries = _max_retries(config)

    registry = TypedRegistry()
    served = asyncio.Event()

    async def handler(request: ping_pb2.PingRequest) -> ping_pb2.PongResponse:
        eprint(
            f"[RPC-SERVE-ERROR] handler deliberately raising for message={request.message!r}"
        )
        served.set()
        # Raising ANY exception here is enough: messagebus.rpc's
        # register_rpc_handler auto-translates it into an ErrorResponse
        # reply (_RPCHandlerAdapter/_exception_to_error_response_payload) --
        # this handler never builds an ErrorResponse by hand.
        raise RuntimeError(f"deliberate rpc handler failure for message {request.message!r}")

    register_rpc_handler(registry, ping_pb2.PingRequest, handler, publisher)

    consume_task = asyncio.create_task(
        consumer.consume([queue], registry, max_retries=max_retries)
    )
    try:
        await asyncio.wait_for(served.wait(), timeout=timeout_s)
        # See _REPLY_GRACE_SECONDS.
        await asyncio.sleep(_REPLY_GRACE_SECONDS)
    finally:
        await consumer.close()
        await consume_task
        await publisher.close()
        await connection.close()

    eprint("[RPC-SERVE-ERROR] served one (deliberately failing) request")


# --------------------------------------------------------------------------
# CLI dispatch
# --------------------------------------------------------------------------

_USAGE = """\
Usage:
  python3 python_helper.py publish-ping <routing_key> <text>
  python3 python_helper.py consume-ping <queue> <timeout_s> [fail_count]
  python3 python_helper.py consume-unregistered <queue> <timeout_s>
  python3 python_helper.py rpc-serve-ping <queue> <timeout_s>
  python3 python_helper.py rpc-call-ping <destination> <text> <timeout_s>
  python3 python_helper.py rpc-serve-error <queue> <timeout_s>
"""


async def _dispatch(argv: list[str]) -> Any:
    if not argv:
        raise ValueError(_USAGE)
    command, args = argv[0], argv[1:]

    if command == "publish-ping":
        if len(args) != 2:
            raise ValueError("publish-ping requires: <routing_key> <text>")
        await cmd_publish_ping(args[0], args[1])
        return None

    if command == "consume-ping":
        if len(args) not in (2, 3):
            raise ValueError("consume-ping requires: <queue> <timeout_s> [fail_count]")
        fail_count = int(args[2]) if len(args) == 3 else 0
        return await cmd_consume_ping(args[0], float(args[1]), fail_count)

    if command == "consume-unregistered":
        if len(args) != 2:
            raise ValueError("consume-unregistered requires: <queue> <timeout_s>")
        return await cmd_consume_unregistered(args[0], float(args[1]))

    if command == "rpc-serve-ping":
        if len(args) != 2:
            raise ValueError("rpc-serve-ping requires: <queue> <timeout_s>")
        await cmd_rpc_serve_ping(args[0], float(args[1]))
        return None

    if command == "rpc-call-ping":
        if len(args) != 3:
            raise ValueError("rpc-call-ping requires: <destination> <text> <timeout_s>")
        return await cmd_rpc_call_ping(args[0], args[1], float(args[2]))

    if command == "rpc-serve-error":
        if len(args) != 2:
            raise ValueError("rpc-serve-error requires: <queue> <timeout_s>")
        await cmd_rpc_serve_error(args[0], float(args[1]))
        return None

    raise ValueError(f"unknown command: {command!r}\n{_USAGE}")


def main() -> None:
    try:
        result = asyncio.run(_dispatch(sys.argv[1:]))
    except Exception as exc:  # noqa: BLE001 -- CLI top level: report and exit non-zero
        eprint(f"[ERROR] {exc}")
        import traceback

        traceback.print_exc(file=sys.stderr)
        sys.exit(1)

    if result is not None:
        print(json.dumps(result))
    sys.exit(0)


if __name__ == "__main__":
    with contextlib.suppress(KeyboardInterrupt):
        main()
