from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import Optional
from pydantic import BaseModel, Field


class ProductEventType(str, Enum):
    CREATED = "CREATED"
    UPDATED = "UPDATED"
    DELETED = "DELETED"


class ProductCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=255)
    description: Optional[str] = None
    price: Decimal = Field(..., gt=0)
    category: Optional[str] = None
    stock: int = Field(default=0, ge=0)


class ProductUpdate(BaseModel):
    name: Optional[str] = Field(None, min_length=1, max_length=255)
    description: Optional[str] = None
    price: Optional[Decimal] = Field(None, gt=0)
    category: Optional[str] = None
    stock: Optional[int] = Field(None, ge=0)


class Product(BaseModel):
    id: str
    name: str
    description: Optional[str] = None
    price: Decimal
    category: Optional[str] = None
    stock: int = 0
    created_at: datetime
    updated_at: datetime


class ProductEvent(BaseModel):
    event_id: str
    event_type: ProductEventType
    product: Product
    timestamp: datetime


class InventoryUpdate(BaseModel):
    product_id: str
    quantity_change: int = Field(..., description="Positive for addition, negative for subtraction")
    reason: Optional[str] = None


class InventoryEvent(BaseModel):
    event_id: str
    product_id: str
    previous_stock: int
    new_stock: int
    quantity_change: int
    reason: Optional[str]
    timestamp: datetime


class APIResponse(BaseModel):
    success: bool
    message: str
    data: Optional[dict] = None
