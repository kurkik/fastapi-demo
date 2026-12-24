from pydantic import BaseModel, Field


class CartEvent(BaseModel):
    cart_id: str
    sku: str
    quantity: int = Field(..., description="Units added; negative when removed")


class Reminder(BaseModel):
    cart_id: str
    email: str


class PageView(BaseModel):
    path: str
    user: str


class StockLevel(BaseModel):
    sku: str
    quantity: int
