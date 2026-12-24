from pydantic import BaseModel, Field


class Reading(BaseModel):
    device_id: str
    value: float = Field(..., description="Measured value, in the sensor's unit")


class Alert(BaseModel):
    device_id: str
    level: str


class Heartbeat(BaseModel):
    uptime_seconds: int


class Command(BaseModel):
    device_id: str
    action: str
