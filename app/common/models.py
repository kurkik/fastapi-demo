from pydantic import BaseModel, Field


class Order(BaseModel):
    id: int = Field(..., examples=[1], description="Order id")
    customer: str
    amount: float


class Invoice(BaseModel):
    order_id: int
    total: float


class Notification(BaseModel):
    recipient: str
    text: str
