import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import Dict

from fastapi import FastAPI, HTTPException, status
from contextlib import asynccontextmanager
from prometheus_fastapi_instrumentator import Instrumentator

from app.config import settings
from app.schemas import (
    CustomerCreate,
    CustomerUpdate,
    Customer,
    CustomerEvent,
    CustomerEventType,
    OrderCreate,
    Order,
    OrderItem,
    OrderEvent,
    OrderEventType,
    OrderStatus,
    OrderStatusUpdate,
    APIResponse,
)
from app.producer import kafka_producer

customers_db: Dict[str, Customer] = {}
orders_db: Dict[str, Order] = {}


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    kafka_producer.close()


app = FastAPI(
    title="Client API",
    description="Customer and Order management API with Kafka event streaming",
    version="1.0.0",
    lifespan=lifespan,
)

Instrumentator().instrument(app).expose(app)


@app.get("/health")
async def health_check():
    return {"status": "healthy", "service": "client-api"}


@app.post("/customers", response_model=APIResponse, status_code=status.HTTP_201_CREATED)
async def create_customer(customer_data: CustomerCreate):
    customer_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc)

    customer = Customer(
        id=customer_id,
        name=customer_data.name,
        email=customer_data.email,
        phone=customer_data.phone,
        address=customer_data.address,
        created_at=now,
        updated_at=now,
    )

    customers_db[customer_id] = customer

    event = CustomerEvent(
        event_id=str(uuid.uuid4()),
        event_type=CustomerEventType.CREATED,
        customer=customer,
        timestamp=now,
    )

    kafka_producer.produce_customer_event(event.model_dump(mode='json'))

    return APIResponse(
        success=True,
        message="Customer created successfully",
        data=customer.model_dump(mode='json'),
    )


@app.get("/customers/{customer_id}", response_model=APIResponse)
async def get_customer(customer_id: str):
    if customer_id not in customers_db:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Customer {customer_id} not found"
        )

    return APIResponse(
        success=True,
        message="Customer retrieved successfully",
        data=customers_db[customer_id].model_dump(mode='json'),
    )


@app.get("/customers", response_model=APIResponse)
async def list_customers():
    customers_list = [c.model_dump(mode='json') for c in customers_db.values()]
    return APIResponse(
        success=True,
        message=f"Retrieved {len(customers_list)} customers",
        data={"customers": customers_list},
    )


@app.put("/customers/{customer_id}", response_model=APIResponse)
async def update_customer(customer_id: str, customer_data: CustomerUpdate):
    if customer_id not in customers_db:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Customer {customer_id} not found"
        )

    existing_customer = customers_db[customer_id]
    now = datetime.now(timezone.utc)

    update_data = customer_data.model_dump(exclude_unset=True)

    updated_customer = Customer(
        id=existing_customer.id,
        name=update_data.get('name', existing_customer.name),
        email=update_data.get('email', existing_customer.email),
        phone=update_data.get('phone', existing_customer.phone),
        address=update_data.get('address', existing_customer.address),
        created_at=existing_customer.created_at,
        updated_at=now,
    )

    customers_db[customer_id] = updated_customer

    event = CustomerEvent(
        event_id=str(uuid.uuid4()),
        event_type=CustomerEventType.UPDATED,
        customer=updated_customer,
        timestamp=now,
    )

    kafka_producer.produce_customer_event(event.model_dump(mode='json'))

    return APIResponse(
        success=True,
        message="Customer updated successfully",
        data=updated_customer.model_dump(mode='json'),
    )


@app.delete("/customers/{customer_id}", response_model=APIResponse)
async def delete_customer(customer_id: str):
    if customer_id not in customers_db:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Customer {customer_id} not found"
        )

    customer = customers_db.pop(customer_id)
    now = datetime.now(timezone.utc)

    event = CustomerEvent(
        event_id=str(uuid.uuid4()),
        event_type=CustomerEventType.DELETED,
        customer=customer,
        timestamp=now,
    )

    kafka_producer.produce_customer_event(event.model_dump(mode='json'))

    return APIResponse(
        success=True,
        message="Customer deleted successfully",
        data=customer.model_dump(mode='json'),
    )


@app.post("/orders", response_model=APIResponse, status_code=status.HTTP_201_CREATED)
async def create_order(order_data: OrderCreate):
    if order_data.customer_id not in customers_db:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Customer {order_data.customer_id} not found"
        )

    order_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc)

    items = [
        OrderItem(
            product_id=item.product_id,
            product_name=item.product_name,
            quantity=item.quantity,
            unit_price=item.unit_price,
        )
        for item in order_data.items
    ]

    total = sum(item.unit_price * item.quantity for item in items)

    order = Order(
        id=order_id,
        customer_id=order_data.customer_id,
        items=items,
        total=total,
        status=OrderStatus.PENDING,
        created_at=now,
        updated_at=now,
    )

    orders_db[order_id] = order

    event = OrderEvent(
        event_id=str(uuid.uuid4()),
        event_type=OrderEventType.CREATED,
        order=order,
        timestamp=now,
    )

    kafka_producer.produce_order_event(event.model_dump(mode='json'))

    return APIResponse(
        success=True,
        message="Order created successfully",
        data=order.model_dump(mode='json'),
    )


@app.get("/orders/{order_id}", response_model=APIResponse)
async def get_order(order_id: str):
    if order_id not in orders_db:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Order {order_id} not found"
        )

    return APIResponse(
        success=True,
        message="Order retrieved successfully",
        data=orders_db[order_id].model_dump(mode='json'),
    )


@app.get("/orders", response_model=APIResponse)
async def list_orders():
    orders_list = [o.model_dump(mode='json') for o in orders_db.values()]
    return APIResponse(
        success=True,
        message=f"Retrieved {len(orders_list)} orders",
        data={"orders": orders_list},
    )


@app.put("/orders/{order_id}/status", response_model=APIResponse)
async def update_order_status(order_id: str, status_update: OrderStatusUpdate):
    if order_id not in orders_db:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Order {order_id} not found"
        )

    existing_order = orders_db[order_id]
    now = datetime.now(timezone.utc)

    if existing_order.status == OrderStatus.CANCELLED:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Cannot update status of a cancelled order"
        )

    if existing_order.status == OrderStatus.DELIVERED:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Cannot update status of a delivered order"
        )

    updated_order = Order(
        id=existing_order.id,
        customer_id=existing_order.customer_id,
        items=existing_order.items,
        total=existing_order.total,
        status=status_update.status,
        created_at=existing_order.created_at,
        updated_at=now,
    )

    orders_db[order_id] = updated_order

    if status_update.status == OrderStatus.CANCELLED:
        event_type = OrderEventType.CANCELLED
    elif status_update.status == OrderStatus.DELIVERED:
        event_type = OrderEventType.COMPLETED
    else:
        event_type = OrderEventType.UPDATED

    event = OrderEvent(
        event_id=str(uuid.uuid4()),
        event_type=event_type,
        order=updated_order,
        timestamp=now,
    )

    kafka_producer.produce_order_event(event.model_dump(mode='json'))

    return APIResponse(
        success=True,
        message=f"Order status updated to {status_update.status.value}",
        data=updated_order.model_dump(mode='json'),
    )
