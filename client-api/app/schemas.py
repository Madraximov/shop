from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import List, Optional
from pydantic import BaseModel, Field, EmailStr


class CustomerEventType(str, Enum):
    CREATED = "CREATED"
    UPDATED = "UPDATED"
    DELETED = "DELETED"


class OrderEventType(str, Enum):
    CREATED = "CREATED"
    UPDATED = "UPDATED"
    CANCELLED = "CANCELLED"
    COMPLETED = "COMPLETED"


class OrderStatus(str, Enum):
    PENDING = "PENDING"
    CONFIRMED = "CONFIRMED"
    PROCESSING = "PROCESSING"
    SHIPPED = "SHIPPED"
    DELIVERED = "DELIVERED"
    CANCELLED = "CANCELLED"


class CustomerCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=255)
    email: str = Field(..., min_length=1)
    phone: Optional[str] = None
    address: Optional[str] = None


class CustomerUpdate(BaseModel):
    name: Optional[str] = Field(None, min_length=1, max_length=255)
    email: Optional[str] = None
    phone: Optional[str] = None
    address: Optional[str] = None


class Customer(BaseModel):
    id: str
    name: str
    email: str
    phone: Optional[str] = None
    address: Optional[str] = None
    created_at: datetime
    updated_at: datetime


class CustomerEvent(BaseModel):
    event_id: str
    event_type: CustomerEventType
    customer: Customer
    timestamp: datetime


class OrderItemCreate(BaseModel):
    product_id: str
    product_name: str
    quantity: int = Field(..., gt=0)
    unit_price: Decimal = Field(..., gt=0)


class OrderItem(BaseModel):
    product_id: str
    product_name: str
    quantity: int
    unit_price: Decimal


class OrderCreate(BaseModel):
    customer_id: str
    items: List[OrderItemCreate] = Field(..., min_length=1)


class Order(BaseModel):
    id: str
    customer_id: str
    items: List[OrderItem]
    total: Decimal
    status: OrderStatus
    created_at: datetime
    updated_at: datetime


class OrderEvent(BaseModel):
    event_id: str
    event_type: OrderEventType
    order: Order
    timestamp: datetime


class OrderStatusUpdate(BaseModel):
    status: OrderStatus


class APIResponse(BaseModel):
    success: bool
    message: str
    data: Optional[dict] = None
