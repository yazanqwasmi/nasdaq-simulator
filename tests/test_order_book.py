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


from core.order_book import OrderBook


def make_book(symbol: str = 'AAPL    ') -> OrderBook:
    return OrderBook(symbol=symbol, event_bus=EventBus())


def test_empty_book_has_no_spread():
    book = make_book()
    assert book.best_bid is None
    assert book.best_ask is None
    assert book.spread is None


def test_add_resting_bid_no_match():
    book = make_book()
    o = make_order('1', 'B', 1851500, 100)
    trades = book.add_order(o)
    assert trades == []
    assert book.best_bid == 1851500


def test_add_resting_ask_no_match():
    book = make_book()
    o = make_order('1', 'S', 1852000, 100)
    trades = book.add_order(o)
    assert trades == []
    assert book.best_ask == 1852000


def test_simple_full_fill():
    book = make_book()
    book.add_order(make_order('passive', 'S', 1852000, 100))
    trades = book.add_order(make_order('aggressor', 'B', 1852000, 100))
    assert len(trades) == 1
    assert trades[0].price == 1852000  # passive price
    assert trades[0].quantity == 100
    assert book.best_ask is None


def test_trade_price_is_passive_price():
    book = make_book()
    # Passive ask at 185.20, aggressor buy at 185.30 — trade at 185.20
    book.add_order(make_order('passive', 'S', 1852000, 50))
    trades = book.add_order(make_order('aggressor', 'B', 1853000, 50))
    assert trades[0].price == 1852000  # not 1853000


def test_price_time_priority():
    """Earlier order at same price matches first."""
    book = make_book()
    import time; t = time.time_ns()
    o1 = Order(order_id='first', token='first', side='S', price=1852000,
               quantity=50, filled=0, timestamp=t, symbol='AAPL    ')
    o2 = Order(order_id='second', token='second', side='S', price=1852000,
               quantity=50, filled=0, timestamp=t+1, symbol='AAPL    ')
    book.add_order(o1)
    book.add_order(o2)
    trades = book.add_order(make_order('aggressor', 'B', 1852000, 50))
    assert len(trades) == 1
    assert trades[0].passive_id == 'first'


def test_partial_fill_across_price_levels():
    book = make_book()
    book.add_order(make_order('p1', 'S', 1852000, 30))
    book.add_order(make_order('p2', 'S', 1852500, 40))
    trades = book.add_order(make_order('agg', 'B', 1853000, 70))
    assert len(trades) == 2
    assert sum(t.quantity for t in trades) == 70


def test_partial_fill_remainder_rests():
    book = make_book()
    book.add_order(make_order('p1', 'S', 1852000, 30))
    trades = book.add_order(make_order('agg', 'B', 1852000, 100))
    assert len(trades) == 1
    assert trades[0].quantity == 30
    # Remaining 70 rests as bid
    assert book.best_bid == 1852000


def test_cancel_removes_from_book():
    book = make_book()
    book.add_order(make_order('1', 'S', 1852000, 100))
    result = book.cancel_order('1')
    assert result is True
    assert book.best_ask is None


def test_cancel_nonexistent_returns_false():
    book = make_book()
    assert book.cancel_order('nope') is False


def test_replace_order_loses_queue_position():
    """Replace removes old order and adds new one at end of queue."""
    book = make_book()
    book.add_order(make_order('first', 'S', 1852000, 50))
    book.add_order(make_order('middle', 'S', 1852000, 50))
    book.add_order(make_order('last', 'S', 1852000, 50))
    # Replace 'first' — it should lose priority
    success, trades = book.replace_order('first', 50, 1852000)
    assert success is True
    # Match 50 shares — should fill 'middle' (now first in queue), not 'first'
    t = book.add_order(make_order('agg', 'B', 1852000, 50))
    assert t[0].passive_id == 'middle'


def test_spread_calculation():
    book = make_book()
    book.add_order(make_order('b', 'B', 1851500, 100))
    book.add_order(make_order('a', 'S', 1852000, 100))
    assert book.spread == 500  # $0.05 in units of $0.0001


def test_events_emitted_on_add():
    bus = EventBus()
    added = []
    bus.subscribe(OrderAdded, added.append)
    book = OrderBook(symbol='AAPL    ', event_bus=bus)
    book.add_order(make_order('1', 'B', 1851500, 100))
    assert len(added) == 1
    assert added[0].order_id == '1'


def test_events_emitted_on_execute():
    bus = EventBus()
    executed = []
    bus.subscribe(OrderExecuted, executed.append)
    book = OrderBook(symbol='AAPL    ', event_bus=bus)
    book.add_order(make_order('p', 'S', 1852000, 100))
    book.add_order(make_order('a', 'B', 1852000, 100))
    assert len(executed) == 1
