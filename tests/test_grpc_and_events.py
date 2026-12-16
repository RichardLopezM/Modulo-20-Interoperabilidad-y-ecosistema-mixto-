from collections.abc import AsyncGenerator

import grpc
import pytest

from orders_grpc import orders_pb2, orders_pb2_grpc
from orders_grpc.client import OrdersGrpcClient
from orders_grpc.publishers import InMemoryOrderEventPublisher
from orders_grpc.server import OrdersGrpcServicer


@pytest.fixture
async def grpc_test_env() -> AsyncGenerator[tuple[str, InMemoryOrderEventPublisher], None]:
    publisher = InMemoryOrderEventPublisher()
    server = grpc.aio.server()
    orders_pb2_grpc.add_OrdersServiceServicer_to_server(
        OrdersGrpcServicer(publisher=publisher),
        server,
    )
    assigned_port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    try:
        yield f"127.0.0.1:{assigned_port}", publisher
    finally:
        await server.stop(grace=0)
        await publisher.close()


async def test_grpc_create_and_get_order_publishes_protobuf_event(
    grpc_test_env: tuple[str, InMemoryOrderEventPublisher],
) -> None:
    target, publisher = grpc_test_env
    client = OrdersGrpcClient(target=target)

    created = await client.create_order(
        product_sku="gpu-5080",
        quantity=2,
        unit_price=1100.0,
        customer_id=42,
    )
    assert created.order_id == 1
    assert created.product_sku == "GPU-5080"
    assert created.total_amount == 2200.0
    assert created.status == "CREATED"

    # Verifica consulta GetOrder por gRPC
    fetched = await client.get_order(order_id=1, customer_id=42)
    assert fetched.order_id == 1
    assert fetched.total_amount == 2200.0

    # Verifica el evento binario Protobuf publicado
    assert len(publisher.raw_wire_messages) == 1
    decoded_event = orders_pb2.OrderCreatedEvent()
    decoded_event.ParseFromString(publisher.raw_wire_messages[0])
    assert decoded_event.order_id == 1
    assert decoded_event.customer_id == 42
    assert decoded_event.product_sku == "GPU-5080"
    assert decoded_event.total_amount == 2200.0


async def test_grpc_rejects_invalid_arguments_and_missing_order(
    grpc_test_env: tuple[str, InMemoryOrderEventPublisher],
) -> None:
    target, publisher = grpc_test_env
    client = OrdersGrpcClient(target=target)

    with pytest.raises(grpc.aio.AioRpcError) as exc_invalid:
        await client.create_order(
            product_sku="ok-1",
            quantity=0,
            unit_price=50.0,
            customer_id=10,
        )
    assert exc_invalid.value.code() == grpc.StatusCode.INVALID_ARGUMENT
    assert publisher.published_events == []

    with pytest.raises(grpc.aio.AioRpcError) as exc_not_found:
        await client.get_order(order_id=999, customer_id=10)
    assert exc_not_found.value.code() == grpc.StatusCode.NOT_FOUND