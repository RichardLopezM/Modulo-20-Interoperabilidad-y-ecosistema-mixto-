import asyncio
from dataclasses import dataclass
import grpc
from orders_grpc import orders_pb2, orders_pb2_grpc


@dataclass
class OrdersGrpcClient:
    target: str = "127.0.0.1:50051"
    timeout_seconds: float = 5.0

    async def create_order(
        self,
        *,
        product_sku: str,
        quantity: int,
        unit_price: float,
        customer_id: int,
    ) -> orders_pb2.OrderResponse:
        async with grpc.aio.insecure_channel(self.target) as channel:
            stub = orders_pb2_grpc.OrdersServiceStub(channel)
            request = orders_pb2.CreateOrderRequest(
                product_sku=product_sku,
                quantity=quantity,
                unit_price=unit_price,
                customer_id=customer_id,
            )
            return await stub.CreateOrder(request, timeout=self.timeout_seconds)

    async def get_order(self, *, order_id: int, customer_id: int) -> orders_pb2.OrderResponse:
        async with grpc.aio.insecure_channel(self.target) as channel:
            stub = orders_pb2_grpc.OrdersServiceStub(channel)
            request = orders_pb2.GetOrderRequest(order_id=order_id, customer_id=customer_id)
            return await stub.GetOrder(request, timeout=self.timeout_seconds)


async def _demo() -> None:
    client = OrdersGrpcClient()
    created = await client.create_order(
        product_sku="nvme-4tb",
        quantity=2,
        unit_price=240.0,
        customer_id=19,
    )
    print(f"Orden creada por gRPC -> ID={created.order_id}, Total=${created.total_amount}")


if __name__ == "__main__":
    asyncio.run(_demo())