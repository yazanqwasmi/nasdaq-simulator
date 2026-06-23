"""Tests for the order book matching engine."""
from core.models import Order, Trade, PriceLevel, BookSnapshot
from core.events import EventBus, OrderAdded, OrderCancelled, OrderExecuted, OrderReplaced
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


def test_eventbus_delivers_to_subscriber():
    bus = EventBus()
    received = []
    bus.subscribe(OrderAdded, received.append)
    evt = OrderAdded(order_id='1', side='B', price=1851500, quantity=100, timestamp=0)
    bus.publish(evt)
    assert len(received) == 1
    assert received[0].order_id == '1'


def test_eventbus_ignores_unregistered_type():
    bus = EventBus()
    received = []
    bus.subscribe(OrderAdded, received.append)
    bus.publish(OrderCancelled(order_id='1', reason='test'))
    assert len(received) == 0


def test_eventbus_multiple_subscribers():
    bus = EventBus()
    a, b = [], []
    bus.subscribe(OrderAdded, a.append)
    bus.subscribe(OrderAdded, b.append)
    bus.publish(OrderAdded(order_id='1', side='B', price=0, quantity=1, timestamp=0))
    assert len(a) == 1 and len(b) == 1
