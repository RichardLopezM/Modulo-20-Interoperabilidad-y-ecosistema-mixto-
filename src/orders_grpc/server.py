import asyncio
import os
import uuid
from datetime import UTC, datetime

import grpc

from orders_grpc import orders_pb2, orders_pb2_grpc
from orders_grpc.publishers import (
    InMemoryOrderEventPublisher,
    OrderEventPublisherPort,
    RabbitMqOrderPublisher,
    RedisStreamOrderPublisher,
)


class OrdersGrpcServicer(orders_pb2_grpc.OrdersServiceServicer):
    def __init__(self, publisher: OrderEventPublisherPort) -> None:
        self._publisher = publisher
        self._orders: dict[int, orders_pb2.OrderResponse] = {}
        self._next_id = 1

    async def CreateOrder(
        self,
        request: orders_pb2.CreateOrderRequest,
        context: grpc.aio.ServicerContext[
            orders_pb2.CreateOrderRequest, orders_pb2.OrderResponse
        ],
    ) -> orders_pb2.OrderResponse:
        clean_sku = request.product_sku.strip().upper()
        if len(clean_sku) < 3:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "El product_sku debe tener al menos 3 caracteres.",
            )
        if request.quantity <= 0 or request.unit_price <= 0:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "La cantidad y el precio unitario deben ser mayores a cero.",
            )
        if request.customer_id <= 0:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "El customer_id debe ser positivo.",
            )

        order_id = self._next_id
        self._next_id += 1
        total_amount = round(request.quantity * request.unit_price, 2)

        response = orders_pb2.OrderResponse(
            order_id=order_id,
            product_sku=clean_sku,
            quantity=request.quantity,
            unit_price=request.unit_price,
            total_amount=total_amount,
            status="CREATED",
            customer_id=request.customer_id,
        )
        self._orders[order_id] = response

        event = orders_pb2.OrderCreatedEvent(
            event_id=str(uuid.uuid4()),
            order_id=order_id,
            customer_id=request.customer_id,
            product_sku=clean_sku,
            total_amount=total_amount,
            occurred_at_iso=datetime.now(UTC).isoformat(),
        )
        await self._publisher.publish_order_created(event)
        return response

    async def GetOrder(
        self,
        request: orders_pb2.GetOrderRequest,
        context: grpc.aio.ServicerContext[
            orders_pb2.GetOrderRequest, orders_pb2.OrderResponse
        ],
    ) -> orders_pb2.OrderResponse:
        found = self._orders.get(request.order_id)
        if found is None or found.customer_id != request.customer_id:
            await context.abort(
                grpc.StatusCode.NOT_FOUND,
                f"Orden {request.order_id} no encontrada para el cliente {request.customer_id}.",
            )
        return found


def create_publisher_from_env() -> OrderEventPublisherPort:
    broker = os.getenv("EVENT_BROKER", "memory").strip().lower()
    if broker == "redis":
        return RedisStreamOrderPublisher(
            redis_url=os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0"),
        )
    if broker == "rabbitmq":
        return RabbitMqOrderPublisher(
            amqp_url=os.getenv("RABBITMQ_URL", "amqp://guest:guest@127.0.0.1:5672/"),
        )
    return InMemoryOrderEventPublisher()


async def serve(bind_addr: str = "127.0.0.1:50051") -> None:
    publisher = create_publisher_from_env()
    server = grpc.aio.server()
    orders_pb2_grpc.add_OrdersServiceServicer_to_server(
        OrdersGrpcServicer(publisher=publisher),
        server,
    )
    server.add_insecure_port(bind_addr)
    await server.start()
    print(f"Servidor gRPC Orders escuchando en {bind_addr}")
    try:
        await server.wait_for_termination()
    finally:
        await publisher.close()


if __name__ == "__main__":
    asyncio.run(serve())