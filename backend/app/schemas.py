from pydantic import BaseModel, Field
from typing import Literal

class JobCreate(BaseModel):
    team: str = Field(min_length=1, max_length=100)
    gpus: Literal[1, 2, 4, 8]
    estimated_minutes: int = Field(gt=0, le=10080)
    priority: Literal["low", "normal", "high"] = "normal"
    idempotency_key: str = Field(min_length=1, max_length=200)

class AdvanceRequest(BaseModel):
    minutes: int = Field(gt=0, le=10080)

class ReplayRequest(BaseModel):
    policy: Literal["fair", "priority_fifo"] = "fair"
    idle_timeout_minutes: int = Field(default=10, ge=1, le=240)
