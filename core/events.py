"""Internal event system that decouples the matching engine from downstream consumers."""
from __future__ import annotations
from dataclasses import dataclass
from typing import Any, Callable


@dataclass
class OrderAdded:
    order_id: str
    side: str
    price: int
    quantity: int
    timestamp: int
    symbol: str = ''


@dataclass
class OrderCancelled:
    order_id: str
    reason: str
    cancelled_shares: int = 0


@dataclass
class OrderExecuted:
    aggressor_id: str
    passive_id: str
    price: int
    quantity: int
    match_id: int
    aggressor_side: str = 'B'


@dataclass
class OrderReplaced:
    old_order_id: str
    new_order_id: str
    new_price: int
    new_quantity: int


class EventBus:
    """Synchronous pub/sub bus; the order book publishes, the ITCH publisher subscribes."""

    def __init__(self) -> None:
        self._subscribers: dict[type, list[Callable[[Any], None]]] = {}

    def subscribe(self, event_type: type, callback: Callable[[Any], None]) -> None:
        self._subscribers.setdefault(event_type, []).append(callback)

    def publish(self, event: Any) -> None:
        for cb in self._subscribers.get(type(event), []):
            cb(event)
