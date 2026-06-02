import hashlib
import json
from dataclasses import dataclass
from enum import Enum, auto


class DedupVerdict(Enum):
    NEW = auto()
    DUPLICATE = auto()
    CONFLICT = auto()


@dataclass(frozen=True)
class CheckResult:
    verdict: DedupVerdict
    # For DUPLICATE/CONFLICT: the outcome recorded the first time we saw this id.
    previous_result: str | None = None


@dataclass
class _Record:
    fingerprint: str
    result: str


class IdempotencyStore:
    """
    Stores dict[str,_Record] where
    key is order_id
    value is _Record which keeps information about the first
    successfully processed order with that order_id

    used for checking if there are conflicts or duplicates in orders
    has 3 results:
    1) NEW - no order_id in _seen
    2) CONFLICT - order_id in _seen, but _Record doesnt match
    3) DUPLICATE - order_id in _seen, but _Record matches
    """
    def __init__(self) -> None:
        self._seen: dict[str, _Record] = {}

    @staticmethod
    def fingerprint(payload: dict) -> str:
        canonical = json.dumps(
            {"item_id": payload["item_id"], "quantity": payload["quantity"]},
            sort_keys=True,
            separators=(",", ":"),
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    def check(self, order_id: str, fingerprint: str) -> CheckResult:
        existing = self._seen.get(order_id)
        if existing is None:
            return CheckResult(DedupVerdict.NEW)
        if existing.fingerprint == fingerprint:
            return CheckResult(DedupVerdict.DUPLICATE, previous_result=existing.result)
        return CheckResult(DedupVerdict.CONFLICT, previous_result=existing.result)

    def record(self, order_id: str, fingerprint: str, result: str) -> None:
        self._seen[order_id] = _Record(fingerprint=fingerprint, result=result)

    def __len__(self) -> int:
        return len(self._seen)
