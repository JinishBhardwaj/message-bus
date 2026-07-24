#!/usr/bin/env python3
"""
Helper script for cross-language round-trip testing.
Publishes or consumes messages via the Python RabbitMQ adapter.

Usage:
  python python_helper.py declare <queue>
  python python_helper.py publish <routing_key> <json_payload>
  python python_helper.py consume <queue> <timeout_seconds> [<fail_count>]

  Note: fail_count can be:
    - 0 (default): succeed on first delivery
    - positive N: fail first N times, then succeed
    - -1: always fail (for max_retries testing)
"""

import asyncio
import json
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

# Add the Python messagebus to the path
python_repo = Path(__file__).parent.parent.parent / "message-bus-python"
sys.path.insert(0, str(python_repo / "src"))

from messagebus.message import Message
from messagebus.rabbitmq import Config, create_consumer
from messagebus.rabbitmq.factory import create_connection as factory_create_connection, create_publisher
from messagebus.rabbitmq.topology import declare_fixed_topology, declare_source_topology


def format_timestamp(dt: datetime) -> str:
    """Format timestamp to ISO8601 with millisecond precision and Z suffix."""
    dt_utc = dt.astimezone(UTC) if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    millis = dt_utc.microsecond // 1000
    return dt_utc.strftime("%Y-%m-%dT%H:%M:%S") + f".{millis:03d}Z"


async def declare_topology(queue: str) -> None:
    """Declare the topology for a given queue without publishing or consuming."""
    print(f"[DECLARE] Declaring topology for queue {queue}", file=sys.stderr)

    config = Config(url="amqp://guest:guest@localhost:5672/")
    connection = await factory_create_connection(config)

    try:
        channel = await connection.channel(publisher_confirms=True)
        try:
            await declare_fixed_topology(channel)
            resolved_config = config.with_defaults()
            retry_ttl = resolved_config.retry_ttl
            assert retry_ttl is not None
            await declare_source_topology(channel, queue, retry_ttl)
        finally:
            await channel.close()

        print(f"[DECLARE] Topology declared successfully", file=sys.stderr)

    finally:
        await connection.close()


async def publish_message(routing_key: str, payload_json: str) -> None:
    """Publish a message with the given payload."""
    print(f"[PUB] Publishing to {routing_key}", file=sys.stderr)

    config = Config(url="amqp://guest:guest@localhost:5672/")
    connection = await factory_create_connection(config)

    try:
        # Declare topology first (ensures queue and bindings exist)
        channel = await connection.channel(publisher_confirms=True)
        try:
            await declare_fixed_topology(channel)
            resolved_config = config.with_defaults()
            retry_ttl = resolved_config.retry_ttl
            assert retry_ttl is not None
            await declare_source_topology(channel, routing_key, retry_ttl)
        finally:
            await channel.close()

        # Now publish
        publisher = create_publisher(connection)

        payload = json.loads(payload_json)
        message = Message(
            message_id=str(uuid.uuid4()),
            content_type="application/json",
            payload=payload,
            created_at=datetime.now(UTC),
            producer="python-test-publisher",
        )

        await publisher.publish(routing_key, message)
        print(f"[PUB] Message published successfully", file=sys.stderr)

    finally:
        await connection.close()


async def consume_message(
    queue: str, timeout_seconds: float, fail_count: int = 0
) -> dict[str, Any]:
    """
    Consume a single message from a queue and return it as JSON.

    Args:
        queue: The queue to consume from
        timeout_seconds: How long to wait for a message
        fail_count:
            - 0: succeed on first delivery
            - positive N: fail first N times, then succeed
            - -1: always fail (for max_retries testing) - will timeout and return "always_failed"

    Returns:
        dict with message data, or {"status": "always_failed"} if fail_count == -1
    """
    print(f"[CON] Starting consumer for queue {queue}", file=sys.stderr)

    config = Config(url="amqp://guest:guest@localhost:5672/")
    connection = await factory_create_connection(config)

    received_message: Message | None = None
    received_event = asyncio.Event()
    failure_count = [0]  # mutable counter in a list

    # Special mode: always fail (for max_retries testing)
    always_fail = fail_count < 0

    async def handler(msg: Message) -> None:
        """Handle a received message."""
        nonlocal received_message
        received_message = msg

        if always_fail:
            # Always fail mode
            failure_count[0] += 1
            print(
                f"[CON] Handler failing deliberately (always-fail mode, delivery #{failure_count[0]})",
                file=sys.stderr,
            )
            raise RuntimeError("Deliberate handler failure for max_retries testing")

        # Normal mode: fail N times, then succeed
        if failure_count[0] < fail_count:
            failure_count[0] += 1
            print(
                f"[CON] Handler failing deliberately (attempt {failure_count[0]}/{fail_count})",
                file=sys.stderr,
            )
            raise RuntimeError("Deliberate handler failure for testing")

        print(f"[CON] Handler succeeded", file=sys.stderr)
        received_event.set()

    try:
        # Pre-declare topology first
        channel = await connection.channel(publisher_confirms=True)
        try:
            await declare_fixed_topology(channel)
            resolved_config = config.with_defaults()
            retry_ttl = resolved_config.retry_ttl
            assert retry_ttl is not None
            await declare_source_topology(channel, queue, retry_ttl)
        finally:
            await channel.close()

        consumer = create_consumer(connection, config)

        # Create tasks for consume and timeout
        consume_task = asyncio.create_task(consumer.consume(queue, handler))

        try:
            # Wait for either the message to be received or timeout
            await asyncio.wait_for(received_event.wait(), timeout=timeout_seconds)
            print(f"[CON] Message received successfully", file=sys.stderr)
        except asyncio.TimeoutError:
            if always_fail:
                # Expected for always-fail mode
                print(f"[CON] Always-fail mode: consumer timed out after {timeout_seconds}s (expected)", file=sys.stderr)
                print(f"[CON] Handler was invoked {failure_count[0]} times and failed every time", file=sys.stderr)
            else:
                print(f"[CON] Timeout waiting for message", file=sys.stderr)
                raise RuntimeError(f"No message received within {timeout_seconds}s")
        finally:
            # Cancel the consume task
            consume_task.cancel()
            try:
                await consume_task
            except asyncio.CancelledError:
                pass

    finally:
        await connection.close()

    # For always-fail mode, return a special marker
    if always_fail:
        return {
            "status": "always_failed",
            "handler_invocations": failure_count[0],
        }

    if received_message is None:
        raise RuntimeError("No message received")

    # Convert message back to JSON-serializable dict
    result = {
        "message_id": received_message.message_id,
        "content_type": received_message.content_type,
        "payload": received_message.payload,
        "created_at": format_timestamp(received_message.created_at),
        "producer": received_message.producer,
        "correlation_id": received_message.correlation_id,
        "headers": received_message.headers or {},
    }

    if received_message.dead_letter is not None:
        result["dead_letter"] = {
            "retry_count": received_message.dead_letter.retry_count,
            "original_routing_key": received_message.dead_letter.original_routing_key,
            "failure_reason": received_message.dead_letter.failure_reason,
            "death_at": format_timestamp(received_message.dead_letter.death_at),
        }

    return result


async def main() -> None:
    """Main entry point."""
    if len(sys.argv) < 2:
        print(
            "Usage: python python_helper.py declare <queue>",
            file=sys.stderr,
        )
        print(
            "   or: python python_helper.py publish <routing_key> <json_payload>",
            file=sys.stderr,
        )
        print(
            "   or: python python_helper.py consume <queue> <timeout> [fail_count]",
            file=sys.stderr,
        )
        sys.exit(1)

    command = sys.argv[1]

    try:
        if command == "declare":
            if len(sys.argv) < 3:
                print("declare requires: <queue>", file=sys.stderr)
                sys.exit(1)
            queue = sys.argv[2]
            await declare_topology(queue)

        elif command == "publish":
            if len(sys.argv) < 4:
                print("publish requires: <routing_key> <json_payload>", file=sys.stderr)
                sys.exit(1)
            routing_key = sys.argv[2]
            payload_json = sys.argv[3]
            await publish_message(routing_key, payload_json)

        elif command == "consume":
            if len(sys.argv) < 4:
                print("consume requires: <queue> <timeout_seconds>", file=sys.stderr)
                sys.exit(1)
            queue = sys.argv[2]
            timeout = float(sys.argv[3])
            fail_count = int(sys.argv[4]) if len(sys.argv) > 4 else 0
            result = await consume_message(queue, timeout, fail_count)
            print(json.dumps(result))

        else:
            print(f"Unknown command: {command}", file=sys.stderr)
            sys.exit(1)

    except Exception as e:
        print(f"[ERROR] {e}", file=sys.stderr)
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
