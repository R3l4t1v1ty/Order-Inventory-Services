import logging
from dataclasses import dataclass

logger = logging.getLogger(__name__)


@dataclass
class ReservationResult:
    success: bool
    remaining: int
    reason: str = ""


class InventoryService:
    """
    Inventory with initial stock given by in memory dict
    Reservation succeeds if enough stock is available, otherwise fails
    """

    def __init__(self, initial_stock: dict[str, int]) -> None:
        self._stock: dict[str, int] = dict(initial_stock)

    def reserve(self, item_id: str, quantity: int) -> ReservationResult:
        available = self._stock.get(item_id, 0)
        if available >= quantity:
            self._stock[item_id] = available - quantity
            return ReservationResult(success=True, remaining=self._stock[item_id])
        reason = (
            f"insufficient stock for {item_id}: "
            f"requested {quantity}, available {available}"
        )
        return ReservationResult(success=False, remaining=available, reason=reason)

    def snapshot(self) -> dict[str, int]:
        return dict(self._stock)
