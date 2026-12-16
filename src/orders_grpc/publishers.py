import json
from dataclasses import dataclass, field
from typing import Protocol

import aio_pika
import redis.asyncio as redis

from orders_grpc import orders_pb2


class OrderEventPublisherPort(Protocol):
    async def publish_order_created(self, event: orders_pb2.OrderCreatedEvent) -> None: ...
    async def close(self) -> None: ...


@dataclass
class InMemoryOrderEventPublisher:
    """Publicador en memoria que conserva tanto el mensaje Protobuf como los bytes serializados."""

    published_events: list[orders_pb2.OrderCreatedEvent] = field(default_factory=list)
    raw_wire_messages: list[bytes] = field(default_factory=list)

    async def publish_order_created(self, event: orders_pb2.OrderCreatedEvent) -> None:
        self.published_events.append(event)
        self.raw_wire_messages.append(event.SerializeToString())

    async def close(self) -> None:
        return None


class RedisStreamOrderPublisher:
    """Publica OrderCreatedEvent en un Stream de Redis (XADD) con payload binario y metadatos."""

    def __init__(self, redis_url: str, stream_key: str = "orders:events") -> None:
        self._client = redis.from_url(redis_url, decode_responses=False)
        self._stream_key = stream_key

    async def publish_order_created(self, event: orders_pb2.OrderCreatedEvent) -> None:
        fields: dict[bytes | str, bytes | str | int | float] = {
            "event_type": "order.created",
            "event_id": event.event_id,
            "order_id": str(event.order_id),
            "customer_id": str(event.customer_id),
            "protobuf_payload": event.SerializeToString(),
            "json_payload": json.dumps(
                {
                    "event_id": event.event_id,
                    "order_id": event.order_id,
                    "customer_id": event.customer_id,
                    "product_sku": event.product_sku,
                    "total_amount": event.total_amount,
                    "occurred_at_iso": event.occurred_at_iso,
                }
            ),
        }
        await self._client.xadd(self._stream_key, fields)  # type: ignore[arg-type]

    async def close(self) -> None:
        await self._client.aclose()


class RabbitMqOrderPublisher:
    """Publica OrderCreatedEvent en un Topic Exchange de RabbitMQ con persistencia en disco."""

    def __init__(
        self,
        amqp_url: str,
        exchange_name: str = "orders.events",
        routing_key: str = "order.created",
    ) -> None:
        self._amqp_url = amqp_url
        self._exchange_name = exchange_name
        self._routing_key = routing_key
        self._connection: aio_pika.abc.AbstractRobustConnection | None = None
        self._channel: aio_pika.abc.AbstractChannel | None = None
        self._exchange: aio_pika.abc.AbstractExchange | None = None

    async def _ensure_connected(self) -> aio_pika.abc.AbstractExchange:
        if self._exchange is None:
            self._connection = await aio_pika.connect_robust(self._amqp_url)
            self._channel = await self._connection.channel()
            self._exchange = await self._channel.declare_exchange(
                self._exchange_name,
                aio_pika.ExchangeType.TOPIC,
                durable=True,
            )
        return self._exchange

    async def publish_order_created(self, event: orders_pb2.OrderCreatedEvent) -> None:
        exchange = await self._ensure_connected()
        message = aio_pika.Message(
            body=event.SerializeToString(),
            content_type="application/x-protobuf",
            message_id=event.event_id,
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            headers={
                "event_type": "order.created",
                "order_id": event.order_id,
                "customer_id": event.customer_id,
            },
        )
        await exchange.publish(message, routing_key=self._routing_key)

    async def close(self) -> None:
        if self._channel is not None:
            await self._channel.close()
        if self._connection is not None:
            await self._connection.close()