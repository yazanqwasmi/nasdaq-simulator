"""Core data structures shared across the order book simulator."""
from __future__ import annotations
from dataclasses import dataclass, field
from collections import deque
from typing import Literal


@dataclass
class Order:
    """A resting or in-flight order in the book."""
    order_id: str
    token: str          # client-assigned 14-char identifier
    side: Literal['B', 'S']
    price: int          # dollars × 10000, always positive integer
    quantity: int
    filled: int = 0
    timestamp: int = 0  # nanoseconds since midnight
    symbol: str = ''

    @property
    def remaining(self) -> int:
        return self.quantity - self.filled


@dataclass
class Trade:
    """A matched execution between two orders."""
    aggressor_id: str
    passive_id: str
    price: int          # passive order's price (always)
    quantity: int
    match_id: int


@dataclass
class PriceLevel:
    """All orders resting at a single price, in arrival order."""
    price: int
    orders: deque[Order] = field(default_factory=deque)


@dataclass
class BookSnapshot:
    """Point-in-time view of the book for display and ITCH publishing."""
    bids: list[tuple[int, int]]  # [(price, total_qty), ...] best first
    asks: list[tuple[int, int]]  # [(price, total_qty), ...] best first
