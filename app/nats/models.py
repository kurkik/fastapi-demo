from pydantic import BaseModel, Field


class Shipment(BaseModel):
    order_id: int
    carrier: str = Field(..., description="Carrier code, as the carriers bucket names it")


class Delivery(BaseModel):
    order_id: int
    status: str


class StockLevel(BaseModel):
    sku: str
    quantity: int
