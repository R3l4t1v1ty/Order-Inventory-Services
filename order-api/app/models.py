"""
Models for order-api request and response.
"""

from typing import Literal
from pydantic import BaseModel,Field


class OrderRequest(BaseModel):
    order_id: str
    item_id: str
    quantity: int = Field(gt=0, description="Must be positive")

class OrderResponse(BaseModel):
    status: Literal["accepted"] = "accepted"
    order_id: str
    correlation_id: str