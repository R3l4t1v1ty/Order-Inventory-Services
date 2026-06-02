from app.idempotency import DedupVerdict, IdempotencyStore


def _payload(item_id="item-1", quantity=2):
    return {"order_id": "1", "item_id": item_id, "quantity": quantity}


def test_unseen_order_is_new():
    store = IdempotencyStore()
    fp = IdempotencyStore.fingerprint(_payload())
    assert store.check("1", fp).verdict is DedupVerdict.NEW


def test_same_id_same_payload_is_duplicate():
    store = IdempotencyStore()
    fp = IdempotencyStore.fingerprint(_payload())
    store.record("1", fp, "RESERVED")
    result = store.check("1", fp)
    assert result.verdict is DedupVerdict.DUPLICATE
    assert result.previous_result == "RESERVED"


def test_same_id_different_payload_is_conflict():
    store = IdempotencyStore()
    fp_first = IdempotencyStore.fingerprint(_payload(quantity=2))
    fp_second = IdempotencyStore.fingerprint(_payload(quantity=9))
    store.record("1", fp_first, "RESERVED")
    result = store.check("1", fp_second)
    assert result.verdict is DedupVerdict.CONFLICT
    assert result.previous_result == "RESERVED"


def test_fingerprint_is_stable_and_ignores_envelope():
    # Same business fields, different envelope -> same fingerprint.
    a = {"order_id": "1", "item_id": "x", "quantity": 3, "correlation_id": "c1"}
    b = {"order_id": "1", "item_id": "x", "quantity": 3, "correlation_id": "c2"}
    assert IdempotencyStore.fingerprint(a) == IdempotencyStore.fingerprint(b)


def test_fingerprint_changes_with_business_fields():
    a = IdempotencyStore.fingerprint({"item_id": "x", "quantity": 3})
    b = IdempotencyStore.fingerprint({"item_id": "x", "quantity": 4})
    assert a != b
