from app.inventory import InventoryService


def test_reserve_success_decrements_stock():
    inv = InventoryService({"item-1": 10})
    result = inv.reserve("item-1", 3)
    assert result.success is True
    assert result.remaining == 7
    assert inv.snapshot()["item-1"] == 7


def test_reserve_insufficient_stock_is_rejected():
    inv = InventoryService({"item-1": 2})
    result = inv.reserve("item-1", 5)
    assert result.success is False
    assert result.remaining == 2  # unchanged
    assert "insufficient" in result.reason
    assert inv.snapshot()["item-1"] == 2


def test_reserve_unknown_item_is_rejected():
    inv = InventoryService({"item-1": 2})
    result = inv.reserve("nope", 1)
    assert result.success is False
    assert result.remaining == 0


def test_reserve_exact_amount_succeeds_to_zero():
    inv = InventoryService({"item-1": 4})
    result = inv.reserve("item-1", 4)
    assert result.success is True
    assert result.remaining == 0
