"""Tests for the order book matching engine."""
from core.models import Order, Trade, PriceLevel, BookSnapshot
from collections import deque
import time


def make_order(order_id: str, side: str, price: int, qty: int, token: str = '') -> Order:
    return Order(
        order_id=order_id,
        token=token or order_id,
        side=side,
        price=price,
        quantity=qty,
        filled=0,
        timestamp=time.time_ns(),
        symbol='AAPL    ',
    )


def test_order_remaining():
    o = make_order('1', 'B', 1851500, 100)
    assert o.remaining == 100
    o.filled = 40
    assert o.remaining == 60


def test_price_level_uses_deque():
    level = PriceLevel(price=1851500, orders=deque())
    assert hasattr(level.orders, 'popleft')
