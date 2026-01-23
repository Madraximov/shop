import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import Dict

from fastapi import FastAPI, HTTPException, status
from contextlib import asynccontextmanager
from prometheus_fastapi_instrumentator import Instrumentator

from app.config import settings
from app.schemas import (
    ProductCreate,
    ProductUpdate,
    Product,
    ProductEvent,
    ProductEventType,
    InventoryUpdate,
    InventoryEvent,
    APIResponse,
)
from app.producer import kafka_producer

products_db: Dict[str, Product] = {}


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    kafka_producer.close()


app = FastAPI(
    title="Shop API",
    description="Product management API with Kafka event streaming",
    version="1.0.0",
    lifespan=lifespan,
)

Instrumentator().instrument(app).expose(app)


@app.get("/health")
async def health_check():
    return {"status": "healthy", "service": "shop-api"}


@app.post("/products", response_model=APIResponse, status_code=status.HTTP_201_CREATED)
async def create_product(product_data: ProductCreate):
    product_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc)

    product = Product(
        id=product_id,
        name=product_data.name,
        description=product_data.description,
        price=product_data.price,
        category=product_data.category,
        stock=product_data.stock,
        created_at=now,
        updated_at=now,
    )

    products_db[product_id] = product

    event = ProductEvent(
        event_id=str(uuid.uuid4()),
        event_type=ProductEventType.CREATED,
        product=product,
        timestamp=now,
    )

    kafka_producer.produce_product_event(event.model_dump(mode='json'))

    return APIResponse(
        success=True,
        message="Product created successfully",
        data=product.model_dump(mode='json'),
    )


@app.get("/products/{product_id}", response_model=APIResponse)
async def get_product(product_id: str):
    if product_id not in products_db:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Product {product_id} not found"
        )

    return APIResponse(
        success=True,
        message="Product retrieved successfully",
        data=products_db[product_id].model_dump(mode='json'),
    )


@app.get("/products", response_model=APIResponse)
async def list_products():
    products_list = [p.model_dump(mode='json') for p in products_db.values()]
    return APIResponse(
        success=True,
        message=f"Retrieved {len(products_list)} products",
        data={"products": products_list},
    )


@app.put("/products/{product_id}", response_model=APIResponse)
async def update_product(product_id: str, product_data: ProductUpdate):
    if product_id not in products_db:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Product {product_id} not found"
        )

    existing_product = products_db[product_id]
    now = datetime.now(timezone.utc)

    update_data = product_data.model_dump(exclude_unset=True)

    updated_product = Product(
        id=existing_product.id,
        name=update_data.get('name', existing_product.name),
        description=update_data.get('description', existing_product.description),
        price=update_data.get('price', existing_product.price),
        category=update_data.get('category', existing_product.category),
        stock=update_data.get('stock', existing_product.stock),
        created_at=existing_product.created_at,
        updated_at=now,
    )

    products_db[product_id] = updated_product

    event = ProductEvent(
        event_id=str(uuid.uuid4()),
        event_type=ProductEventType.UPDATED,
        product=updated_product,
        timestamp=now,
    )

    kafka_producer.produce_product_event(event.model_dump(mode='json'))

    return APIResponse(
        success=True,
        message="Product updated successfully",
        data=updated_product.model_dump(mode='json'),
    )


@app.delete("/products/{product_id}", response_model=APIResponse)
async def delete_product(product_id: str):
    if product_id not in products_db:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Product {product_id} not found"
        )

    product = products_db.pop(product_id)
    now = datetime.now(timezone.utc)

    event = ProductEvent(
        event_id=str(uuid.uuid4()),
        event_type=ProductEventType.DELETED,
        product=product,
        timestamp=now,
    )

    kafka_producer.produce_product_event(event.model_dump(mode='json'))

    return APIResponse(
        success=True,
        message="Product deleted successfully",
        data=product.model_dump(mode='json'),
    )


@app.post("/inventory/update", response_model=APIResponse)
async def update_inventory(inventory_data: InventoryUpdate):
    if inventory_data.product_id not in products_db:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Product {inventory_data.product_id} not found"
        )

    product = products_db[inventory_data.product_id]
    previous_stock = product.stock
    new_stock = previous_stock + inventory_data.quantity_change

    if new_stock < 0:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Insufficient stock. Current: {previous_stock}, requested change: {inventory_data.quantity_change}"
        )

    now = datetime.now(timezone.utc)

    updated_product = Product(
        id=product.id,
        name=product.name,
        description=product.description,
        price=product.price,
        category=product.category,
        stock=new_stock,
        created_at=product.created_at,
        updated_at=now,
    )
    products_db[inventory_data.product_id] = updated_product

    event = InventoryEvent(
        event_id=str(uuid.uuid4()),
        product_id=inventory_data.product_id,
        previous_stock=previous_stock,
        new_stock=new_stock,
        quantity_change=inventory_data.quantity_change,
        reason=inventory_data.reason,
        timestamp=now,
    )

    kafka_producer.produce_inventory_event(event.model_dump(mode='json'))

    return APIResponse(
        success=True,
        message=f"Inventory updated: {previous_stock} -> {new_stock}",
        data={
            "product_id": inventory_data.product_id,
            "previous_stock": previous_stock,
            "new_stock": new_stock,
            "quantity_change": inventory_data.quantity_change,
        },
    )
