# NASDAQ Order Book Simulator Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a production-inspired NASDAQ order book simulator implementing OUCH 4.2 (TCP order entry) and ITCH 5.0 (UDP multicast market data) protocols with a full matching engine, test clients, and market simulator.

**Architecture:** A layered system where the core matching engine is protocol-agnostic; the gateway layer wraps it in OUCH over TCP; the market data layer broadcasts state changes as ITCH over UDP multicast. An internal EventBus decouples the matching engine from the publisher.

**Tech Stack:** Python 3.11+, asyncio, sortedcontainers, struct (big-endian), socket (UDP multicast), pytest, pytest-asyncio

## Global Constraints

- Python 3.11+ only
- Dependencies: `sortedcontainers`, `pytest`, `pytest-asyncio` — no external message queue libraries
- All prices: `int` (dollars × 10000), never `float`. E.g. $185.15 → `1851500`
- All timestamps: nanoseconds since midnight as `int` (uint64)
- Byte order: big-endian throughout (`>` in all struct format strings)
- No ORM, no database — everything in memory
- `dataclasses` throughout, no plain dicts for structured data
- Type hints everywhere
- Every module needs a module-level docstring explaining its role

---

## File Map

| File | Responsibility |
|------|----------------|
| `core/models.py` | Order, Trade, PriceLevel, BookSnapshot dataclasses |
| `core/events.py` | EventBus + event dataclasses (OrderAdded, OrderCancelled, etc.) |
| `core/order_book.py` | Price-time priority matching engine using SortedDict |
| `gateway/ouch.py` | OUCH binary pack/unpack; struct format strings; dispatch table |
| `gateway/session.py` | Per-client async connection handler; token↔order_id mapping |
| `gateway/server.py` | asyncio.start_server wrapper; routes connections to ClientSession |
| `market_data/itch.py` | ITCH binary serialization for all 6 message types |
| `market_data/publisher.py` | UDP multicast sender; subscribes to EventBus; stamps seq_no |
| `client/ouch_client.py` | Async TCP OUCH client; prints trade blotter |
| `client/itch_listener.py` | UDP multicast receiver; local book reconstruction; ASCII display |
| `simulator/market_sim.py` | Random order flow generator; N participant coroutines |
| `main.py` | asyncio.gather over all services; SIGINT shutdown |
| `tests/test_order_book.py` | Matching engine unit tests |
| `tests/test_ouch.py` | OUCH round-trip and framing tests |
| `tests/test_itch.py` | ITCH serialization, length prefix, and sequence number tests |
| `requirements.txt` | `sortedcontainers`, `pytest`, `pytest-asyncio` |

---

## Task 1: Project Scaffold + requirements.txt

**Files:**
- Create: `requirements.txt`
- Create: `core/__init__.py`, `gateway/__init__.py`, `market_data/__init__.py`
- Create: `client/__init__.py`, `simulator/__init__.py`, `tests/__init__.py`
- Create: `pytest.ini`

**Interfaces:**
- Produces: runnable `pytest` environment

- [ ] **Step 1: Create requirements.txt**

```
sortedcontainers==2.4.0
pytest==8.3.5
pytest-asyncio==0.24.0
```

- [ ] **Step 2: Create pytest.ini**

```ini
[pytest]
asyncio_mode = auto
```

- [ ] **Step 3: Create all `__init__.py` files (empty)**

```bash
mkdir -p core gateway market_data client simulator tests
touch core/__init__.py gateway/__init__.py market_data/__init__.py \
      client/__init__.py simulator/__init__.py tests/__init__.py
```

- [ ] **Step 4: Install dependencies**

```bash
pip install -r requirements.txt
```

Expected: all packages install without error.

- [ ] **Step 5: Commit**

```bash
git init && git add requirements.txt pytest.ini core/__init__.py gateway/__init__.py \
  market_data/__init__.py client/__init__.py simulator/__init__.py tests/__init__.py
git commit -m "feat: project scaffold and dependencies"
```

---

## Task 2: core/models.py — Data Structures

**Files:**
- Create: `core/models.py`
- Test: `tests/test_order_book.py` (partial — imports only)

**Interfaces:**
- Produces:
  - `Order(order_id: str, token: str, side: Literal['B','S'], price: int, quantity: int, filled: int, timestamp: int, symbol: str)` — `.remaining: int` property
  - `Trade(aggressor_id: str, passive_id: str, price: int, quantity: int, match_id: int)`
  - `PriceLevel(price: int, orders: deque[Order])`
  - `BookSnapshot(bids: list[tuple[int,int]], asks: list[tuple[int,int]])`

- [ ] **Step 1: Write failing import test**

Create `tests/test_order_book.py`:
```python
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
```

Run: `pytest tests/test_order_book.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'core.models'`

- [ ] **Step 2: Implement core/models.py**

```python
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
```

- [ ] **Step 3: Run tests**

```bash
pytest tests/test_order_book.py -v
```
Expected: PASS

- [ ] **Step 4: Commit**

```bash
git add core/models.py tests/test_order_book.py
git commit -m "feat: core data models (Order, Trade, PriceLevel, BookSnapshot)"
```

---

## Task 3: core/events.py — EventBus

**Files:**
- Create: `core/events.py`

**Interfaces:**
- Consumes: nothing
- Produces:
  - `OrderAdded(order_id, side, price, quantity, timestamp)`
  - `OrderCancelled(order_id, reason)`
  - `OrderExecuted(aggressor_id, passive_id, price, quantity, match_id)`
  - `OrderReplaced(old_order_id, new_order_id, new_price, new_quantity)`
  - `EventBus.subscribe(event_type: type, callback: Callable) -> None`
  - `EventBus.publish(event: Any) -> None`

- [ ] **Step 1: Write failing tests**

Append to `tests/test_order_book.py`:
```python
from core.events import EventBus, OrderAdded, OrderCancelled, OrderExecuted, OrderReplaced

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
```

Run: `pytest tests/test_order_book.py::test_eventbus_delivers_to_subscriber -v`
Expected: FAIL

- [ ] **Step 2: Implement core/events.py**

```python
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


@dataclass
class OrderCancelled:
    order_id: str
    reason: str


@dataclass
class OrderExecuted:
    aggressor_id: str
    passive_id: str
    price: int
    quantity: int
    match_id: int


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
```

- [ ] **Step 3: Run tests**

```bash
pytest tests/test_order_book.py -k "eventbus" -v
```
Expected: all 3 PASS

- [ ] **Step 4: Commit**

```bash
git add core/events.py tests/test_order_book.py
git commit -m "feat: EventBus with typed pub/sub"
```

---

## Task 4: core/order_book.py — Matching Engine

**Files:**
- Create: `core/order_book.py`

**Interfaces:**
- Consumes: `Order`, `Trade`, `PriceLevel`, `BookSnapshot` from `core.models`; `EventBus`, `OrderAdded`, `OrderCancelled`, `OrderExecuted`, `OrderReplaced` from `core.events`
- Produces:
  - `OrderBook(symbol: str, event_bus: EventBus)`
  - `OrderBook.add_order(order: Order) -> list[Trade]`
  - `OrderBook.cancel_order(order_id: str) -> bool`
  - `OrderBook.replace_order(order_id: str, new_qty: int, new_price: int) -> tuple[bool, list[Trade]]`
  - `OrderBook.best_bid -> int | None`
  - `OrderBook.best_ask -> int | None`
  - `OrderBook.spread -> int | None`
  - `OrderBook.snapshot() -> BookSnapshot`

- [ ] **Step 1: Write failing order book tests**

Append to `tests/test_order_book.py`:
```python
from core.order_book import OrderBook
from core.events import EventBus, OrderAdded, OrderExecuted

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
```

Run: `pytest tests/test_order_book.py -k "book" -v`
Expected: FAIL (no order_book module)

- [ ] **Step 2: Implement core/order_book.py**

```python
"""Price-time priority matching engine backed by SortedDict."""
from __future__ import annotations
import time
from collections import deque
from typing import Optional

from sortedcontainers import SortedDict

from core.events import (
    EventBus, OrderAdded, OrderCancelled, OrderExecuted, OrderReplaced,
)
from core.models import BookSnapshot, Order, PriceLevel, Trade


class OrderBook:
    """Central limit order book for a single symbol.

    Bids are stored with negated price keys so iteration always yields
    the highest bid first. Asks use positive keys for lowest-ask-first.
    """

    def __init__(self, symbol: str, event_bus: EventBus) -> None:
        self.symbol = symbol
        self._event_bus = event_bus
        # key: -price (so highest bid sorts first)
        self._bids: SortedDict[int, PriceLevel] = SortedDict()
        # key: +price (so lowest ask sorts first)
        self._asks: SortedDict[int, PriceLevel] = SortedDict()
        # order_id -> Order for O(1) cancel/replace
        self._orders: dict[str, Order] = {}
        self._match_counter = 0

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def add_order(self, order: Order) -> list[Trade]:
        """Add order to book, matching immediately if possible.

        Returns a list of Trade objects for each fill that occurred.
        Any remaining quantity rests in the book.
        """
        trades: list[Trade] = []
        if order.side == 'B':
            trades = self._match_buy(order)
        else:
            trades = self._match_sell(order)

        if order.remaining > 0:
            self._rest_order(order)

        self._event_bus.publish(OrderAdded(
            order_id=order.order_id,
            side=order.side,
            price=order.price,
            quantity=order.quantity,
            timestamp=order.timestamp,
        ))
        return trades

    def cancel_order(self, order_id: str) -> bool:
        """Remove order from book. Returns False if order not found."""
        order = self._orders.pop(order_id, None)
        if order is None:
            return False
        self._remove_from_level(order)
        self._event_bus.publish(OrderCancelled(order_id=order_id, reason='user'))
        return True

    def replace_order(
        self, order_id: str, new_qty: int, new_price: int
    ) -> tuple[bool, list[Trade]]:
        """Cancel existing order and add replacement with new timestamp.

        The replacement loses queue position (new timestamp).
        Returns (success, trades_from_new_order).
        """
        old_order = self._orders.get(order_id)
        if old_order is None:
            return False, []

        new_id = f"{order_id}_r{time.time_ns()}"
        new_order = Order(
            order_id=new_id,
            token=old_order.token,
            side=old_order.side,
            price=new_price,
            quantity=new_qty,
            filled=0,
            timestamp=time.time_ns(),
            symbol=old_order.symbol,
        )

        self._orders.pop(order_id)
        self._remove_from_level(old_order)

        trades = self.add_order(new_order)

        self._event_bus.publish(OrderReplaced(
            old_order_id=order_id,
            new_order_id=new_id,
            new_price=new_price,
            new_quantity=new_qty,
        ))
        return True, trades

    @property
    def best_bid(self) -> Optional[int]:
        if not self._bids:
            return None
        return -self._bids.keys()[0]

    @property
    def best_ask(self) -> Optional[int]:
        if not self._asks:
            return None
        return self._asks.keys()[0]

    @property
    def spread(self) -> Optional[int]:
        if self.best_bid is None or self.best_ask is None:
            return None
        return self.best_ask - self.best_bid

    def snapshot(self) -> BookSnapshot:
        bids: list[tuple[int, int]] = []
        for neg_price, level in self._bids.items():
            total = sum(o.remaining for o in level.orders)
            if total > 0:
                bids.append((-neg_price, total))

        asks: list[tuple[int, int]] = []
        for price, level in self._asks.items():
            total = sum(o.remaining for o in level.orders)
            if total > 0:
                asks.append((price, total))

        return BookSnapshot(bids=bids, asks=asks)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _match_buy(self, order: Order) -> list[Trade]:
        trades: list[Trade] = []
        while order.remaining > 0 and self._asks:
            best_ask_price = self._asks.keys()[0]
            if best_ask_price > order.price:
                break
            level = self._asks[best_ask_price]
            trades.extend(self._fill_against_level(order, level))
            if not level.orders:
                del self._asks[best_ask_price]
        return trades

    def _match_sell(self, order: Order) -> list[Trade]:
        trades: list[Trade] = []
        while order.remaining > 0 and self._bids:
            best_bid_neg = self._bids.keys()[0]
            best_bid_price = -best_bid_neg
            if best_bid_price < order.price:
                break
            level = self._bids[best_bid_neg]
            trades.extend(self._fill_against_level(order, level))
            if not level.orders:
                del self._bids[best_bid_neg]
        return trades

    def _fill_against_level(
        self, aggressor: Order, level: PriceLevel
    ) -> list[Trade]:
        trades: list[Trade] = []
        while level.orders and aggressor.remaining > 0:
            passive = level.orders[0]
            fill_qty = min(aggressor.remaining, passive.remaining)
            self._match_counter += 1

            trade = Trade(
                aggressor_id=aggressor.order_id,
                passive_id=passive.order_id,
                price=passive.price,  # always trade at passive price
                quantity=fill_qty,
                match_id=self._match_counter,
            )
            aggressor.filled += fill_qty
            passive.filled += fill_qty

            self._event_bus.publish(OrderExecuted(
                aggressor_id=aggressor.order_id,
                passive_id=passive.order_id,
                price=passive.price,
                quantity=fill_qty,
                match_id=self._match_counter,
            ))

            if passive.remaining == 0:
                level.orders.popleft()
                self._orders.pop(passive.order_id, None)

            trades.append(trade)
        return trades

    def _rest_order(self, order: Order) -> None:
        if order.side == 'B':
            key = -order.price
            if key not in self._bids:
                self._bids[key] = PriceLevel(price=order.price)
            self._bids[key].orders.append(order)
        else:
            if order.price not in self._asks:
                self._asks[order.price] = PriceLevel(price=order.price)
            self._asks[order.price].orders.append(order)
        self._orders[order.order_id] = order

    def _remove_from_level(self, order: Order) -> None:
        if order.side == 'B':
            key = -order.price
            level = self._bids.get(key)
        else:
            level = self._asks.get(order.price)

        if level is None:
            return
        try:
            level.orders.remove(order)
        except ValueError:
            pass
        if not level.orders:
            if order.side == 'B':
                self._bids.pop(-order.price, None)
            else:
                self._asks.pop(order.price, None)
```

- [ ] **Step 3: Run all order book tests**

```bash
pytest tests/test_order_book.py -v
```
Expected: all tests PASS

- [ ] **Step 4: Commit**

```bash
git add core/order_book.py tests/test_order_book.py
git commit -m "feat: price-time priority matching engine with EventBus integration"
```

---

## Task 5: gateway/ouch.py — OUCH Binary Protocol

**Files:**
- Create: `gateway/ouch.py`
- Create: `tests/test_ouch.py`

**Interfaces:**
- Produces:
  - `INBOUND_SIZES: dict[bytes, int]` — maps message type byte → remaining bytes to read
  - `parse_enter_order(payload: bytes) -> EnterOrder`
  - `parse_cancel_order(payload: bytes) -> CancelOrder`
  - `parse_replace_order(payload: bytes) -> ReplaceOrder`
  - `pack_accepted(token, side, shares, symbol, price, order_ref) -> bytes`
  - `pack_rejected(token, reason) -> bytes`
  - `pack_executed(token, executed_shares, execution_price, match_id) -> bytes`
  - `pack_cancelled(token, cancelled_shares, reason) -> bytes`
  - `pack_replaced(old_token, new_token, shares, price) -> bytes`
  - All inbound dataclasses: `EnterOrder`, `CancelOrder`, `ReplaceOrder`

- [ ] **Step 1: Write failing OUCH tests**

Create `tests/test_ouch.py`:
```python
"""Round-trip and framing tests for OUCH binary protocol."""
import struct
from gateway.ouch import (
    INBOUND_SIZES,
    parse_enter_order, parse_cancel_order, parse_replace_order,
    pack_accepted, pack_rejected, pack_executed, pack_cancelled, pack_replaced,
    EnterOrder, CancelOrder, ReplaceOrder,
)


def _pad_token(s: str) -> bytes:
    return s.encode().ljust(14)[:14]


def _pad_symbol(s: str) -> bytes:
    return s.encode().ljust(8)[:8]


class TestRoundTrip:
    def test_enter_order_roundtrip(self):
        token = _pad_token('ORDER001')
        raw = struct.pack('>14scI8sII',
                          token, b'B', 100, _pad_symbol('AAPL'), 1851500, 0)
        msg = parse_enter_order(raw)
        assert msg.token == token
        assert msg.side == b'B'
        assert msg.shares == 100
        assert msg.symbol == _pad_symbol('AAPL')
        assert msg.price == 1851500
        assert msg.time_in_force == 0

    def test_cancel_order_roundtrip(self):
        token = _pad_token('ORDER001')
        raw = struct.pack('>14sI', token, 50)
        msg = parse_cancel_order(raw)
        assert msg.token == token
        assert msg.shares == 50

    def test_replace_order_roundtrip(self):
        old = _pad_token('ORDER001')
        new = _pad_token('ORDER002')
        raw = struct.pack('>14s14sII', old, new, 200, 1852000)
        msg = parse_replace_order(raw)
        assert msg.existing_token == old
        assert msg.new_token == new
        assert msg.shares == 200
        assert msg.price == 1852000


class TestOutboundMessages:
    def test_accepted_size(self):
        data = pack_accepted(_pad_token('T'), b'B', 100, _pad_symbol('AAPL'), 1851500, 42)
        assert len(data) == 40  # 1+14+1+4+8+4+8

    def test_rejected_size(self):
        data = pack_rejected(_pad_token('T'), b'D')
        assert len(data) == 16  # 1+14+1

    def test_executed_size(self):
        data = pack_executed(_pad_token('T'), 50, 1852000, 7)
        assert len(data) == 31  # 1+14+4+4+8

    def test_cancelled_size(self):
        data = pack_cancelled(_pad_token('T'), 100, b'U')
        assert len(data) == 20  # 1+14+4+1

    def test_replaced_size(self):
        data = pack_replaced(_pad_token('OLD'), _pad_token('NEW'), 100, 1852000)
        assert len(data) == 37  # 1+14+14+4+4

    def test_accepted_first_byte_is_type(self):
        data = pack_accepted(_pad_token('T'), b'B', 10, _pad_symbol('X'), 100, 1)
        assert data[0:1] == b'A'

    def test_rejected_first_byte_is_type(self):
        data = pack_rejected(_pad_token('T'), b'D')
        assert data[0:1] == b'J'


class TestFraming:
    def test_inbound_sizes_cover_all_types(self):
        assert b'O' in INBOUND_SIZES
        assert b'X' in INBOUND_SIZES
        assert b'U' in INBOUND_SIZES

    def test_enter_order_remaining_bytes(self):
        # 14+1+4+8+4+4 = 35
        assert INBOUND_SIZES[b'O'] == 35

    def test_cancel_order_remaining_bytes(self):
        # 14+4 = 18
        assert INBOUND_SIZES[b'X'] == 18

    def test_replace_order_remaining_bytes(self):
        # 14+14+4+4 = 36
        assert INBOUND_SIZES[b'U'] == 36
```

Run: `pytest tests/test_ouch.py -v`
Expected: FAIL (no gateway.ouch module)

- [ ] **Step 2: Implement gateway/ouch.py**

```python
"""OUCH 4.2 binary protocol pack/unpack.

Inbound (client → gateway): Enter Order ('O'), Cancel ('X'), Replace ('U').
Outbound (gateway → client): Accepted ('A'), Rejected ('J'), Executed ('E'),
                               Cancelled ('C'), Replaced ('R').
All fields big-endian. Prices are int (dollars × 10000).
"""
from __future__ import annotations
import struct
from dataclasses import dataclass

# ---------------------------------------------------------------------------
# Inbound struct formats (payload bytes AFTER the 1-byte type)
# ---------------------------------------------------------------------------
_ENTER_FMT = '>14scI8sII'   # token, side, shares, symbol, price, tif
_CANCEL_FMT = '>14sI'       # token, shares
_REPLACE_FMT = '>14s14sII'  # existing_token, new_token, shares, price

# Dispatch table: type_byte -> remaining bytes to read after type
INBOUND_SIZES: dict[bytes, int] = {
    b'O': struct.calcsize(_ENTER_FMT),    # 35
    b'X': struct.calcsize(_CANCEL_FMT),   # 18
    b'U': struct.calcsize(_REPLACE_FMT),  # 36
}

# ---------------------------------------------------------------------------
# Outbound struct formats (include type byte)
# ---------------------------------------------------------------------------
_ACCEPTED_FMT = '>c14scI8sIQ'   # type A, token, side, shares, symbol, price, order_ref
_REJECTED_FMT = '>c14sc'        # type J, token, reason
_EXECUTED_FMT = '>c14sIIQ'      # type E, token, exec_shares, exec_price, match_id
_CANCELLED_FMT = '>c14sIc'      # type C, token, cancelled_shares, reason
_REPLACED_FMT = '>c14s14sII'    # type R, old_token, new_token, shares, price


# ---------------------------------------------------------------------------
# Inbound dataclasses
# ---------------------------------------------------------------------------
@dataclass
class EnterOrder:
    token: bytes
    side: bytes     # b'B' or b'S'
    shares: int
    symbol: bytes
    price: int
    time_in_force: int


@dataclass
class CancelOrder:
    token: bytes
    shares: int


@dataclass
class ReplaceOrder:
    existing_token: bytes
    new_token: bytes
    shares: int
    price: int


# ---------------------------------------------------------------------------
# Inbound parsers
# ---------------------------------------------------------------------------
def parse_enter_order(payload: bytes) -> EnterOrder:
    token, side, shares, symbol, price, tif = struct.unpack(_ENTER_FMT, payload)
    return EnterOrder(token=token, side=side, shares=shares,
                      symbol=symbol, price=price, time_in_force=tif)


def parse_cancel_order(payload: bytes) -> CancelOrder:
    token, shares = struct.unpack(_CANCEL_FMT, payload)
    return CancelOrder(token=token, shares=shares)


def parse_replace_order(payload: bytes) -> ReplaceOrder:
    old_tok, new_tok, shares, price = struct.unpack(_REPLACE_FMT, payload)
    return ReplaceOrder(existing_token=old_tok, new_token=new_tok,
                        shares=shares, price=price)


# ---------------------------------------------------------------------------
# Outbound packers
# ---------------------------------------------------------------------------
def pack_accepted(
    token: bytes, side: bytes, shares: int, symbol: bytes, price: int, order_ref: int
) -> bytes:
    return struct.pack(_ACCEPTED_FMT, b'A', token, side, shares, symbol, price, order_ref)


def pack_rejected(token: bytes, reason: bytes) -> bytes:
    return struct.pack(_REJECTED_FMT, b'J', token, reason)


def pack_executed(token: bytes, executed_shares: int, execution_price: int, match_id: int) -> bytes:
    return struct.pack(_EXECUTED_FMT, b'E', token, executed_shares, execution_price, match_id)


def pack_cancelled(token: bytes, cancelled_shares: int, reason: bytes) -> bytes:
    return struct.pack(_CANCELLED_FMT, b'C', token, cancelled_shares, reason)


def pack_replaced(old_token: bytes, new_token: bytes, shares: int, price: int) -> bytes:
    return struct.pack(_REPLACED_FMT, b'R', old_token, new_token, shares, price)
```

- [ ] **Step 3: Run OUCH tests**

```bash
pytest tests/test_ouch.py -v
```
Expected: all tests PASS

- [ ] **Step 4: Commit**

```bash
git add gateway/ouch.py tests/test_ouch.py
git commit -m "feat: OUCH 4.2 binary protocol pack/unpack with round-trip tests"
```

---

## Task 6: gateway/session.py + gateway/server.py

**Files:**
- Create: `gateway/session.py`
- Create: `gateway/server.py`

**Interfaces:**
- Consumes: `OrderBook`, `EventBus`, all from `gateway/ouch.py`
- Produces:
  - `ClientSession(reader, writer, order_book, event_bus)` — `.run() -> Coroutine`
  - `OrderGateway(order_book, event_bus, host, port)` — `.start() -> Coroutine`

- [ ] **Step 1: Implement gateway/session.py**

```python
"""Per-connection OUCH session state and message dispatch."""
from __future__ import annotations
import asyncio
import logging
import time
from typing import Optional

from core.events import EventBus
from core.models import Order
from core.order_book import OrderBook
from gateway.ouch import (
    INBOUND_SIZES,
    parse_cancel_order, parse_enter_order, parse_replace_order,
    pack_accepted, pack_cancelled, pack_executed, pack_rejected, pack_replaced,
)

logger = logging.getLogger(__name__)

_ORDER_REF_COUNTER = 0


def _next_order_ref() -> int:
    global _ORDER_REF_COUNTER
    _ORDER_REF_COUNTER += 1
    return _ORDER_REF_COUNTER


class ClientSession:
    """Handles one TCP client connection: reads OUCH, writes responses."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        order_book: OrderBook,
    ) -> None:
        self.reader = reader
        self.writer = writer
        self.addr = writer.get_extra_info('peername')
        self.order_book = order_book
        # token (bytes) -> order_id (str)
        self.token_to_order_id: dict[bytes, str] = {}

    async def run(self) -> None:
        logger.info("Client connected: %s", self.addr)
        try:
            while True:
                type_byte = await self.reader.readexactly(1)
                remaining = INBOUND_SIZES.get(type_byte)
                if remaining is None:
                    logger.warning("Unknown OUCH type %r from %s", type_byte, self.addr)
                    break
                payload = await self.reader.readexactly(remaining)
                await self._dispatch(type_byte, payload)
        except asyncio.IncompleteReadError:
            logger.info("Client disconnected: %s", self.addr)
        finally:
            self.writer.close()
            await self.writer.wait_closed()

    async def _dispatch(self, msg_type: bytes, payload: bytes) -> None:
        if msg_type == b'O':
            await self._handle_enter(payload)
        elif msg_type == b'X':
            await self._handle_cancel(payload)
        elif msg_type == b'U':
            await self._handle_replace(payload)

    async def _handle_enter(self, payload: bytes) -> None:
        msg = parse_enter_order(payload)
        token = msg.token

        # Validation
        if token in self.token_to_order_id:
            self._write(pack_rejected(token, b'D'))  # Duplicate
            return
        if msg.side not in (b'B', b'S'):
            self._write(pack_rejected(token, b'S'))  # Invalid side
            return
        if msg.price <= 0:
            self._write(pack_rejected(token, b'P'))  # Invalid price
            return
        if msg.shares <= 0:
            self._write(pack_rejected(token, b'Q'))  # Invalid quantity
            return

        order_ref = _next_order_ref()
        order_id = str(order_ref)
        self.token_to_order_id[token] = order_id

        side_char = msg.side.decode()
        order = Order(
            order_id=order_id,
            token=token.decode().strip(),
            side=side_char,  # type: ignore[arg-type]
            price=msg.price,
            quantity=msg.shares,
            filled=0,
            timestamp=time.time_ns(),
            symbol=msg.symbol.decode().strip(),
        )

        # NASDAQ behaviour: send Accepted before triggering match
        self._write(pack_accepted(token, msg.side, msg.shares, msg.symbol,
                                   msg.price, order_ref))
        await self.writer.drain()

        trades = self.order_book.add_order(order)
        for trade in trades:
            self._write(pack_executed(token, trade.quantity, trade.price, trade.match_id))
        if trades:
            await self.writer.drain()

    async def _handle_cancel(self, payload: bytes) -> None:
        msg = parse_cancel_order(payload)
        token = msg.token
        order_id = self.token_to_order_id.get(token)
        if order_id is None:
            return
        cancelled = self.order_book.cancel_order(order_id)
        if cancelled:
            self.token_to_order_id.pop(token, None)
            self._write(pack_cancelled(token, msg.shares, b'U'))
            await self.writer.drain()

    async def _handle_replace(self, payload: bytes) -> None:
        msg = parse_replace_order(payload)
        order_id = self.token_to_order_id.get(msg.existing_token)
        if order_id is None:
            return

        success, trades = self.order_book.replace_order(order_id, msg.shares, msg.price)
        if not success:
            return

        self.token_to_order_id.pop(msg.existing_token, None)
        new_order_id = list(self.order_book._orders.keys())[-1] if self.order_book._orders else order_id
        self.token_to_order_id[msg.new_token] = new_order_id

        self._write(pack_replaced(msg.existing_token, msg.new_token, msg.shares, msg.price))
        for trade in trades:
            self._write(pack_executed(msg.new_token, trade.quantity, trade.price, trade.match_id))
        await self.writer.drain()

    def _write(self, data: bytes) -> None:
        self.writer.write(data)
```

- [ ] **Step 2: Implement gateway/server.py**

```python
"""Async TCP server that accepts OUCH connections and routes them to ClientSession."""
from __future__ import annotations
import asyncio
import logging

from core.events import EventBus
from core.order_book import OrderBook
from gateway.session import ClientSession

logger = logging.getLogger(__name__)


class OrderGateway:
    """Wraps asyncio.start_server; creates one ClientSession per connection."""

    def __init__(
        self,
        order_book: OrderBook,
        event_bus: EventBus,
        host: str = '127.0.0.1',
        port: int = 9100,
    ) -> None:
        self.order_book = order_book
        self.event_bus = event_bus
        self.host = host
        self.port = port

    async def start(self) -> None:
        server = await asyncio.start_server(
            self._handle_client, self.host, self.port
        )
        logger.info("OUCH gateway listening on %s:%d", self.host, self.port)
        async with server:
            await server.serve_forever()

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        session = ClientSession(reader, writer, self.order_book)
        await session.run()
```

- [ ] **Step 3: Smoke test gateway (manual)**

```bash
python -c "
import asyncio
from core.events import EventBus
from core.order_book import OrderBook
from gateway.server import OrderGateway

async def main():
    bus = EventBus()
    book = OrderBook('AAPL    ', bus)
    gw = OrderGateway(book, bus)
    task = asyncio.create_task(gw.start())
    await asyncio.sleep(0.1)
    task.cancel()
    print('Gateway started OK')

asyncio.run(main())
"
```
Expected: prints "Gateway started OK" without exception.

- [ ] **Step 4: Commit**

```bash
git add gateway/session.py gateway/server.py
git commit -m "feat: OUCH gateway TCP server with per-client session handler"
```

---

## Task 7: market_data/itch.py — ITCH Serialization

**Files:**
- Create: `market_data/itch.py`
- Create: `tests/test_itch.py`

**Interfaces:**
- Produces:
  - `pack_system_event(timestamp, event_code) -> bytes` — includes 2-byte length prefix
  - `pack_add_order(timestamp, order_ref, side, shares, symbol, price) -> bytes`
  - `pack_order_executed(timestamp, order_ref, executed_shares, match_id) -> bytes`
  - `pack_order_cancelled(timestamp, order_ref, cancelled_shares) -> bytes`
  - `pack_order_replaced(timestamp, old_ref, new_ref, shares, price) -> bytes`
  - `pack_trade(timestamp, match_id, side, shares, symbol, price) -> bytes`
  - `ITCH_MESSAGE_SIZES: dict[bytes, int]` — type → payload size (without length prefix)

- [ ] **Step 1: Write failing ITCH tests**

Create `tests/test_itch.py`:
```python
"""Tests for ITCH 5.0 binary serialization."""
import struct
from market_data.itch import (
    pack_system_event, pack_add_order, pack_order_executed,
    pack_order_cancelled, pack_order_replaced, pack_trade,
    ITCH_MESSAGE_SIZES,
)


def _unpack_length_prefix(data: bytes) -> tuple[int, bytes]:
    """Strip 2-byte length prefix, return (declared_length, payload)."""
    length = struct.unpack('>H', data[:2])[0]
    return length, data[2:]


class TestMessageSizes:
    def test_system_event_length(self):
        data = pack_system_event(0, b'O')
        length, payload = _unpack_length_prefix(data)
        assert len(payload) == 10       # type(1)+ts(8)+code(1)
        assert length == 10

    def test_add_order_length(self):
        data = pack_add_order(0, 1, b'B', 100, b'AAPL    ', 1851500)
        length, payload = _unpack_length_prefix(data)
        assert len(payload) == 34       # type(1)+ts(8)+ref(8)+side(1)+qty(4)+sym(8)+px(4)
        assert length == 34

    def test_order_executed_length(self):
        data = pack_order_executed(0, 1, 50, 99)
        length, payload = _unpack_length_prefix(data)
        assert len(payload) == 29       # type(1)+ts(8)+ref(8)+qty(4)+match(8)
        assert length == 29

    def test_order_cancelled_length(self):
        data = pack_order_cancelled(0, 1, 50)
        length, payload = _unpack_length_prefix(data)
        assert len(payload) == 21       # type(1)+ts(8)+ref(8)+qty(4)
        assert length == 21

    def test_order_replaced_length(self):
        data = pack_order_replaced(0, 1, 2, 100, 1852000)
        length, payload = _unpack_length_prefix(data)
        assert len(payload) == 33       # type(1)+ts(8)+old(8)+new(8)+qty(4)+px(4)
        assert length == 33

    def test_trade_length(self):
        data = pack_trade(0, 99, b'B', 100, b'AAPL    ', 1852000)
        length, payload = _unpack_length_prefix(data)
        assert len(payload) == 34       # type(1)+ts(8)+match(8)+side(1)+qty(4)+sym(8)+px(4)
        assert length == 34

    def test_length_prefix_matches_payload(self):
        for fn, args in [
            (pack_system_event, (123, b'O')),
            (pack_add_order, (123, 1, b'B', 100, b'AAPL    ', 1851500)),
            (pack_order_executed, (123, 1, 50, 7)),
            (pack_order_cancelled, (123, 1, 50)),
            (pack_order_replaced, (123, 1, 2, 100, 1852000)),
            (pack_trade, (123, 7, b'B', 100, b'AAPL    ', 1852000)),
        ]:
            data = fn(*args)
            declared, payload = _unpack_length_prefix(data)
            assert declared == len(payload), f"Mismatch in {fn.__name__}"

    def test_message_type_bytes_correct(self):
        assert pack_system_event(0, b'O')[2:3] == b'S'
        assert pack_add_order(0, 1, b'B', 100, b'AAPL    ', 0)[2:3] == b'A'
        assert pack_order_executed(0, 1, 50, 7)[2:3] == b'E'
        assert pack_order_cancelled(0, 1, 50)[2:3] == b'X'
        assert pack_order_replaced(0, 1, 2, 100, 0)[2:3] == b'U'
        assert pack_trade(0, 7, b'B', 100, b'AAPL    ', 0)[2:3] == b'P'
```

Run: `pytest tests/test_itch.py -v`
Expected: FAIL

- [ ] **Step 2: Implement market_data/itch.py**

```python
"""ITCH 5.0 binary serialization for all 6 outbound message types.

Every function returns: 2-byte big-endian length prefix + ITCH payload.
The publisher prepends an 8-byte sequence number before sending over UDP.
"""
from __future__ import annotations
import struct

# ---------------------------------------------------------------------------
# Message struct formats (include type byte)
# ---------------------------------------------------------------------------
_SYS_FMT = '>cQc'          # type S, timestamp(8), event_code(1)       = 10
_ADD_FMT = '>cQQcI8sI'     # type A, ts(8), ref(8), side(1), qty(4), sym(8), px(4) = 34
_EXEC_FMT = '>cQQIQ'       # type E, ts(8), ref(8), qty(4), match(8)   = 29
_CANCEL_FMT = '>cQQI'      # type X, ts(8), ref(8), qty(4)             = 21
_REPLACE_FMT = '>cQQQII'   # type U, ts(8), old(8), new(8), qty(4), px(4) = 33
_TRADE_FMT = '>cQQcI8sI'   # type P, ts(8), match(8), side(1), qty(4), sym(8), px(4) = 34

# Map type byte -> payload size (without the 2-byte length prefix)
ITCH_MESSAGE_SIZES: dict[bytes, int] = {
    b'S': struct.calcsize(_SYS_FMT),
    b'A': struct.calcsize(_ADD_FMT),
    b'E': struct.calcsize(_EXEC_FMT),
    b'X': struct.calcsize(_CANCEL_FMT),
    b'U': struct.calcsize(_REPLACE_FMT),
    b'P': struct.calcsize(_TRADE_FMT),
}


def _frame(payload: bytes) -> bytes:
    """Prepend 2-byte big-endian length to payload."""
    return struct.pack('>H', len(payload)) + payload


def pack_system_event(timestamp: int, event_code: bytes) -> bytes:
    return _frame(struct.pack(_SYS_FMT, b'S', timestamp, event_code))


def pack_add_order(
    timestamp: int, order_ref: int, side: bytes, shares: int,
    symbol: bytes, price: int
) -> bytes:
    return _frame(struct.pack(_ADD_FMT, b'A', timestamp, order_ref,
                               side, shares, symbol, price))


def pack_order_executed(
    timestamp: int, order_ref: int, executed_shares: int, match_id: int
) -> bytes:
    return _frame(struct.pack(_EXEC_FMT, b'E', timestamp, order_ref,
                               executed_shares, match_id))


def pack_order_cancelled(
    timestamp: int, order_ref: int, cancelled_shares: int
) -> bytes:
    return _frame(struct.pack(_CANCEL_FMT, b'X', timestamp, order_ref, cancelled_shares))


def pack_order_replaced(
    timestamp: int, old_ref: int, new_ref: int, shares: int, price: int
) -> bytes:
    return _frame(struct.pack(_REPLACE_FMT, b'U', timestamp, old_ref,
                               new_ref, shares, price))


def pack_trade(
    timestamp: int, match_id: int, side: bytes, shares: int,
    symbol: bytes, price: int
) -> bytes:
    return _frame(struct.pack(_TRADE_FMT, b'P', timestamp, match_id,
                               side, shares, symbol, price))
```

- [ ] **Step 3: Run ITCH tests**

```bash
pytest tests/test_itch.py -v
```
Expected: all PASS

- [ ] **Step 4: Commit**

```bash
git add market_data/itch.py tests/test_itch.py
git commit -m "feat: ITCH 5.0 binary serialization with length-prefix framing"
```

---

## Task 8: market_data/publisher.py — UDP Multicast Publisher

**Files:**
- Create: `market_data/publisher.py`
- Test: append to `tests/test_itch.py`

**Interfaces:**
- Consumes: `EventBus` from `core.events`; all `pack_*` from `market_data.itch`
- Produces:
  - `ITCHPublisher(event_bus: EventBus, mcast_group='239.0.0.1', port=9200)`
  - `ITCHPublisher.start() -> None` — sets up socket and subscribes to EventBus
  - `ITCHPublisher.sequence_number -> int` — current monotonic counter

- [ ] **Step 1: Write sequence number test**

Append to `tests/test_itch.py`:
```python
from unittest.mock import patch, MagicMock
from core.events import EventBus, OrderAdded, OrderExecuted, OrderCancelled, OrderReplaced
from market_data.publisher import ITCHPublisher


def _make_publisher() -> tuple[ITCHPublisher, list[bytes]]:
    """Return a publisher with a mock socket that captures sent payloads."""
    bus = EventBus()
    pub = ITCHPublisher(event_bus=bus)
    sent: list[bytes] = []

    mock_sock = MagicMock()
    mock_sock.sendto = lambda data, addr: sent.append(data)
    pub._sock = mock_sock
    pub._started = True

    # Subscribe manually
    bus.subscribe(OrderAdded, pub._on_order_added)
    bus.subscribe(OrderExecuted, pub._on_order_executed)
    bus.subscribe(OrderCancelled, pub._on_order_cancelled)
    bus.subscribe(OrderReplaced, pub._on_order_replaced)

    return pub, sent


def test_sequence_numbers_increment():
    pub, sent = _make_publisher()
    bus = pub._event_bus

    bus.publish(OrderAdded(order_id='1', side='B', price=1851500, quantity=100, timestamp=0))
    bus.publish(OrderAdded(order_id='2', side='S', price=1852000, quantity=50, timestamp=0))

    assert len(sent) == 2
    seq1 = struct.unpack('>Q', sent[0][:8])[0]
    seq2 = struct.unpack('>Q', sent[1][:8])[0]
    assert seq2 == seq1 + 1


def test_udp_payload_structure():
    """Each UDP datagram = seq_no(8) + length(2) + itch_payload."""
    pub, sent = _make_publisher()
    pub._event_bus.publish(
        OrderAdded(order_id='42', side='B', price=1851500, quantity=100, timestamp=999)
    )
    assert len(sent) == 1
    data = sent[0]
    # First 8 bytes: sequence number
    seq = struct.unpack('>Q', data[:8])[0]
    assert seq >= 1
    # Next 2 bytes: ITCH message length
    length = struct.unpack('>H', data[8:10])[0]
    # Remaining: ITCH message of declared length
    assert len(data[10:]) == length
    assert data[10:11] == b'A'  # Add Order type
```

- [ ] **Step 2: Implement market_data/publisher.py**

```python
"""UDP multicast ITCH publisher.

Subscribes to the EventBus and sends an ITCH message for every book event.
Each UDP datagram: seq_no(8, uint64, big-endian) + framed ITCH message.
"""
from __future__ import annotations
import socket
import struct
import time
import logging

from core.events import (
    EventBus, OrderAdded, OrderCancelled, OrderExecuted, OrderReplaced,
)
from market_data.itch import (
    pack_add_order, pack_order_cancelled, pack_order_executed,
    pack_order_replaced, pack_system_event, pack_trade,
)

logger = logging.getLogger(__name__)


class ITCHPublisher:
    """Listens to EventBus events and multicasts them as ITCH messages."""

    MCAST_TTL = 1

    def __init__(
        self,
        event_bus: EventBus,
        mcast_group: str = '239.0.0.1',
        port: int = 9200,
    ) -> None:
        self._event_bus = event_bus
        self._mcast_group = mcast_group
        self._port = port
        self._seq: int = 0
        self._sock: socket.socket | None = None
        self._started: bool = False

    def start(self) -> None:
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        self._sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, self.MCAST_TTL)
        self._started = True

        self._event_bus.subscribe(OrderAdded, self._on_order_added)
        self._event_bus.subscribe(OrderExecuted, self._on_order_executed)
        self._event_bus.subscribe(OrderCancelled, self._on_order_cancelled)
        self._event_bus.subscribe(OrderReplaced, self._on_order_replaced)

        # Announce market session open
        self._send(pack_system_event(time.time_ns(), b'O'))
        logger.info("ITCH publisher started on %s:%d", self._mcast_group, self._port)

    @property
    def sequence_number(self) -> int:
        return self._seq

    def _send(self, itch_msg: bytes) -> None:
        self._seq += 1
        seq_bytes = struct.pack('>Q', self._seq)
        datagram = seq_bytes + itch_msg
        if self._sock:
            self._sock.sendto(datagram, (self._mcast_group, self._port))

    def _on_order_added(self, evt: OrderAdded) -> None:
        # order_ref = hash of order_id for consistent uint64 mapping
        order_ref = abs(hash(evt.order_id)) & 0xFFFFFFFFFFFFFFFF
        symbol = evt.order_id.encode().ljust(8)[:8]  # placeholder; real impl gets from book
        self._send(pack_add_order(
            timestamp=evt.timestamp,
            order_ref=order_ref,
            side=evt.side.encode(),
            shares=evt.quantity,
            symbol=symbol,
            price=evt.price,
        ))

    def _on_order_executed(self, evt: OrderExecuted) -> None:
        order_ref = abs(hash(evt.passive_id)) & 0xFFFFFFFFFFFFFFFF
        self._send(pack_order_executed(
            timestamp=time.time_ns(),
            order_ref=order_ref,
            executed_shares=evt.quantity,
            match_id=evt.match_id,
        ))
        self._send(pack_trade(
            timestamp=time.time_ns(),
            match_id=evt.match_id,
            side=b'B',
            shares=evt.quantity,
            symbol=b'        ',
            price=evt.price,
        ))

    def _on_order_cancelled(self, evt: OrderCancelled) -> None:
        order_ref = abs(hash(evt.order_id)) & 0xFFFFFFFFFFFFFFFF
        self._send(pack_order_cancelled(
            timestamp=time.time_ns(),
            order_ref=order_ref,
            cancelled_shares=0,
        ))

    def _on_order_replaced(self, evt: OrderReplaced) -> None:
        old_ref = abs(hash(evt.old_order_id)) & 0xFFFFFFFFFFFFFFFF
        new_ref = abs(hash(evt.new_order_id)) & 0xFFFFFFFFFFFFFFFF
        self._send(pack_order_replaced(
            timestamp=time.time_ns(),
            old_ref=old_ref,
            new_ref=new_ref,
            shares=evt.new_quantity,
            price=evt.new_price,
        ))
```

- [ ] **Step 3: Run ITCH tests including publisher tests**

```bash
pytest tests/test_itch.py -v
```
Expected: all PASS

- [ ] **Step 4: Commit**

```bash
git add market_data/publisher.py tests/test_itch.py
git commit -m "feat: ITCH UDP multicast publisher with monotonic sequence numbers"
```

---

## Task 9: client/ouch_client.py — OUCH TCP Client

**Files:**
- Create: `client/ouch_client.py`

**Interfaces:**
- Produces:
  - `OUCHClient(host='127.0.0.1', port=9100)`
  - `await OUCHClient.connect()`
  - `await OUCHClient.enter_order(token, side, shares, symbol, price, tif=0) -> None`
  - `await OUCHClient.cancel_order(token, shares) -> None`
  - `await OUCHClient.replace_order(existing_token, new_token, shares, price) -> None`
  - `await OUCHClient.read_responses(callback) -> None` — calls callback(msg_type, fields) for each message

- [ ] **Step 1: Implement client/ouch_client.py**

```python
"""Async OUCH 4.2 TCP client for testing and simulation."""
from __future__ import annotations
import asyncio
import struct
import logging
from dataclasses import dataclass
from typing import Callable, Awaitable

logger = logging.getLogger(__name__)

# Outbound (we send): Enter, Cancel, Replace
_ENTER_FMT = '>c14scI8sII'
_CANCEL_FMT = '>c14sI'
_REPLACE_FMT = '>c14s14sII'

# Inbound (we receive): sizes after the type byte
_INBOUND_SIZES = {
    b'A': 39,   # Accepted: token(14)+side(1)+shares(4)+symbol(8)+price(4)+order_ref(8) - 1 already read
    b'J': 15,   # Rejected: token(14)+reason(1)
    b'E': 30,   # Executed: token(14)+shares(4)+price(4)+match_id(8)
    b'C': 19,   # Cancelled: token(14)+shares(4)+reason(1)
    b'R': 36,   # Replaced: old_token(14)+new_token(14)+shares(4)+price(4)
}

_ACCEPTED_PAYLOAD_FMT = '>14scI8sIQ'   # without leading type byte
_REJECTED_PAYLOAD_FMT = '>14sc'
_EXECUTED_PAYLOAD_FMT = '>14sIIQ'
_CANCELLED_PAYLOAD_FMT = '>14sIc'
_REPLACED_PAYLOAD_FMT = '>14s14sII'


def _pad(s: str, width: int) -> bytes:
    return s.encode().ljust(width)[:width]


class OUCHClient:
    """Async OUCH client. Call connect() before sending orders."""

    def __init__(self, host: str = '127.0.0.1', port: int = 9100) -> None:
        self.host = host
        self.port = port
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._fills: list[dict] = []

    async def connect(self) -> None:
        self._reader, self._writer = await asyncio.open_connection(self.host, self.port)
        logger.info("Connected to OUCH gateway %s:%d", self.host, self.port)

    async def enter_order(
        self, token: str, side: str, shares: int, symbol: str,
        price: int, tif: int = 0
    ) -> None:
        msg = struct.pack(
            _ENTER_FMT,
            b'O', _pad(token, 14), side.encode()[:1], shares,
            _pad(symbol, 8), price, tif,
        )
        self._writer.write(msg)
        await self._writer.drain()

    async def cancel_order(self, token: str, shares: int) -> None:
        msg = struct.pack(_CANCEL_FMT, b'X', _pad(token, 14), shares)
        self._writer.write(msg)
        await self._writer.drain()

    async def replace_order(
        self, existing_token: str, new_token: str, shares: int, price: int
    ) -> None:
        msg = struct.pack(
            _REPLACE_FMT,
            b'U', _pad(existing_token, 14), _pad(new_token, 14), shares, price,
        )
        self._writer.write(msg)
        await self._writer.drain()

    async def read_responses(self, duration: float = 5.0) -> None:
        """Read inbound messages for `duration` seconds, printing a trade blotter."""
        deadline = asyncio.get_event_loop().time() + duration
        while asyncio.get_event_loop().time() < deadline:
            try:
                type_byte = await asyncio.wait_for(
                    self._reader.readexactly(1), timeout=0.1
                )
            except asyncio.TimeoutError:
                continue
            except asyncio.IncompleteReadError:
                break

            remaining = _INBOUND_SIZES.get(type_byte, 0)
            if remaining == 0:
                continue
            payload = await self._reader.readexactly(remaining)
            self._handle_inbound(type_byte, payload)

    def _handle_inbound(self, msg_type: bytes, payload: bytes) -> None:
        if msg_type == b'A':
            token, side, shares, symbol, price, order_ref = struct.unpack(
                _ACCEPTED_PAYLOAD_FMT, payload
            )
            logger.info(
                "[ACCEPTED] token=%s side=%s qty=%d sym=%s price=$%.4f ref=%d",
                token.decode().strip(), side.decode(), shares,
                symbol.decode().strip(), price / 10000, order_ref,
            )
        elif msg_type == b'E':
            token, exec_shares, exec_price, match_id = struct.unpack(
                _EXECUTED_PAYLOAD_FMT, payload
            )
            self._fills.append({'token': token, 'qty': exec_shares,
                                 'price': exec_price, 'match_id': match_id})
            print(
                f"[FILL] token={token.decode().strip()} "
                f"qty={exec_shares} price=${exec_price/10000:.4f} "
                f"match_id={match_id}"
            )
        elif msg_type == b'J':
            token, reason = struct.unpack(_REJECTED_PAYLOAD_FMT, payload)
            logger.warning("[REJECTED] token=%s reason=%s",
                           token.decode().strip(), reason.decode())
        elif msg_type == b'C':
            token, shares, reason = struct.unpack(_CANCELLED_PAYLOAD_FMT, payload)
            logger.info("[CANCELLED] token=%s shares=%d reason=%s",
                        token.decode().strip(), shares, reason.decode())
        elif msg_type == b'R':
            old_tok, new_tok, shares, price = struct.unpack(_REPLACED_PAYLOAD_FMT, payload)
            logger.info("[REPLACED] old=%s new=%s qty=%d price=$%.4f",
                        old_tok.decode().strip(), new_tok.decode().strip(),
                        shares, price / 10000)

    async def disconnect(self) -> None:
        if self._writer:
            self._writer.close()
            await self._writer.wait_closed()
```

- [ ] **Step 2: Commit**

```bash
git add client/ouch_client.py
git commit -m "feat: async OUCH client with trade blotter output"
```

---

## Task 10: client/itch_listener.py — ITCH Multicast Listener

**Files:**
- Create: `client/itch_listener.py`

**Interfaces:**
- Produces:
  - `ITCHListener(mcast_group='239.0.0.1', port=9200, symbol='AAPL')`
  - `await ITCHListener.run()` — listens indefinitely, printing ASCII book on each update

- [ ] **Step 1: Implement client/itch_listener.py**

```python
"""ITCH 5.0 multicast listener that reconstructs a local order book view.

Prints a live ASCII order book after every received message.
Logs a warning when sequence number gaps are detected.
"""
from __future__ import annotations
import asyncio
import logging
import socket
import struct
from collections import defaultdict

logger = logging.getLogger(__name__)

_SEQ_FMT = '>Q'    # 8-byte sequence number prepended by publisher
_LEN_FMT = '>H'    # 2-byte length prefix on ITCH message
_ADD_ORDER_FMT = '>QQcI8sI'      # ts, ref, side, qty, sym, px  (after type byte)
_EXEC_FMT = '>QQIQx' if False else '>QQIQ'  # ts, ref, qty, match (after type byte)
_CANCEL_FMT = '>QQI'              # ts, ref, qty (after type byte)
_REPLACE_FMT = '>QQQII'           # ts, old_ref, new_ref, qty, px (after type byte)


class LocalBook:
    """Maintains a simplified local view of one side of the book."""

    def __init__(self) -> None:
        # order_ref -> (price, remaining_qty, side)
        self._orders: dict[int, tuple[int, int, str]] = {}
        # price -> total qty
        self._bids: dict[int, int] = defaultdict(int)
        self._asks: dict[int, int] = defaultdict(int)

    def add(self, ref: int, side: bytes, qty: int, price: int) -> None:
        s = side.decode()
        self._orders[ref] = (price, qty, s)
        if s == 'B':
            self._bids[price] += qty
        else:
            self._asks[price] += qty

    def execute(self, ref: int, qty: int) -> None:
        if ref not in self._orders:
            return
        price, remaining, side = self._orders[ref]
        new_remaining = max(0, remaining - qty)
        self._orders[ref] = (price, new_remaining, side)
        if side == 'B':
            self._bids[price] = max(0, self._bids[price] - qty)
        else:
            self._asks[price] = max(0, self._asks[price] - qty)

    def cancel(self, ref: int, qty: int) -> None:
        self.execute(ref, qty)

    def replace(self, old_ref: int, new_ref: int, qty: int, price: int) -> None:
        if old_ref in self._orders:
            _, _, side = self._orders.pop(old_ref)
            old_price, old_qty, _ = self._orders.get(old_ref, (price, 0, side))
            self.add(new_ref, side.encode(), qty, price)

    def top_bids(self, n: int = 5) -> list[tuple[int, int]]:
        return sorted(
            [(p, q) for p, q in self._bids.items() if q > 0],
            reverse=True
        )[:n]

    def top_asks(self, n: int = 5) -> list[tuple[int, int]]:
        return sorted(
            [(p, q) for p, q in self._asks.items() if q > 0]
        )[:n]


class ITCHListener:
    """Receives ITCH multicast datagrams, reconstructs book, prints ASCII display."""

    def __init__(
        self,
        mcast_group: str = '239.0.0.1',
        port: int = 9200,
        symbol: str = 'AAPL',
    ) -> None:
        self._mcast_group = mcast_group
        self._port = port
        self._symbol = symbol
        self._book = LocalBook()
        self._last_seq: int = 0

    def _make_socket(self) -> socket.socket:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(('', self._port))
        mreq = struct.pack('4sL', socket.inet_aton(self._mcast_group), socket.INADDR_ANY)
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
        sock.setblocking(False)
        return sock

    async def run(self) -> None:
        sock = self._make_socket()
        loop = asyncio.get_event_loop()
        logger.info("ITCH listener joined %s:%d", self._mcast_group, self._port)

        while True:
            try:
                data = await loop.sock_recv(sock, 65535)
                self._handle_datagram(data)
            except Exception as exc:
                logger.error("ITCH listener error: %s", exc)
                await asyncio.sleep(0.01)

    def _handle_datagram(self, data: bytes) -> None:
        if len(data) < 10:
            return
        seq = struct.unpack('>Q', data[:8])[0]
        if self._last_seq > 0 and seq != self._last_seq + 1:
            logger.warning("ITCH sequence gap: expected %d got %d",
                           self._last_seq + 1, seq)
        self._last_seq = seq

        itch_data = data[8:]
        if len(itch_data) < 2:
            return
        length = struct.unpack('>H', itch_data[:2])[0]
        payload = itch_data[2:]
        if len(payload) < length:
            return

        msg_type = payload[0:1]
        body = payload[1:length]
        self._dispatch(msg_type, body)
        self._print_book()

    def _dispatch(self, msg_type: bytes, body: bytes) -> None:
        try:
            if msg_type == b'A' and len(body) >= 33:
                ts, ref, side, qty, sym, px = struct.unpack('>QQcI8sI', body[:33])
                self._book.add(ref, side, qty, px)
            elif msg_type == b'E' and len(body) >= 28:
                ts, ref, qty, match = struct.unpack('>QQIQ', body[:28])
                self._book.execute(ref, qty)
            elif msg_type == b'X' and len(body) >= 20:
                ts, ref, qty = struct.unpack('>QQI', body[:20])
                self._book.cancel(ref, qty)
            elif msg_type == b'U' and len(body) >= 32:
                ts, old_ref, new_ref, qty, px = struct.unpack('>QQQII', body[:32])
                self._book.replace(old_ref, new_ref, qty, px)
        except struct.error as e:
            logger.debug("Failed to parse ITCH %r: %s", msg_type, e)

    def _print_book(self) -> None:
        bids = self._book.top_bids(5)
        asks = self._book.top_asks(5)
        width = 40

        lines = [
            f"╔{'═' * (width - 2)}╗",
            f"║  {'':^10} {self._symbol} ORDER BOOK {'':^10}  ║",
            f"║  {'BIDS':<20}{'ASKS':>16}  ║",
        ]
        rows = max(len(bids), len(asks))
        for i in range(rows):
            bid = f"{bids[i][1]} @ ${bids[i][0]/10000:.2f}" if i < len(bids) else ''
            ask = f"${asks[i][0]/10000:.2f}  {asks[i][1]}" if i < len(asks) else ''
            lines.append(f"║  {bid:<20}{ask:>16}  ║")
        lines.append(f"╚{'═' * (width - 2)}╝")

        # Move cursor up and redraw
        print(f"\033[{len(lines)+1}A", end='')
        for line in lines:
            print(line)
```

- [ ] **Step 2: Commit**

```bash
git add client/itch_listener.py
git commit -m "feat: ITCH multicast listener with ASCII order book display"
```

---

## Task 11: simulator/market_sim.py — Random Order Flow

**Files:**
- Create: `simulator/market_sim.py`

**Interfaces:**
- Consumes: `OUCHClient` from `client.ouch_client`
- Produces:
  - `MarketSimulator(num_participants=5, order_rate_per_second=10, initial_mid_price=185.00, price_std_dev=0.05)`
  - `await MarketSimulator.run(duration: float) -> dict` — returns summary stats

- [ ] **Step 1: Implement simulator/market_sim.py**

```python
"""Random order flow generator for stress-testing the simulator.

Each participant is an independent asyncio task that sends OUCH orders.
Mix: 60% limit orders, 30% aggressive (crossing), 10% cancels.
"""
from __future__ import annotations
import asyncio
import logging
import random
import time
from dataclasses import dataclass, field

from client.ouch_client import OUCHClient

logger = logging.getLogger(__name__)


@dataclass
class SimStats:
    total_orders: int = 0
    total_fills: int = 0
    fill_prices: list[int] = field(default_factory=list)
    final_bid: int = 0
    final_ask: int = 0


class MarketSimulator:
    """Spawns N participant coroutines, each independently sending OUCH orders."""

    SYMBOL = 'AAPL    '

    def __init__(
        self,
        num_participants: int = 5,
        order_rate_per_second: float = 10.0,
        initial_mid_price: float = 185.00,
        price_std_dev: float = 0.05,
        host: str = '127.0.0.1',
        port: int = 9100,
    ) -> None:
        self.num_participants = num_participants
        self.order_rate = order_rate_per_second
        # Store in int units (× 10000)
        self._mid_price: int = int(initial_mid_price * 10_000)
        self._price_std_dev: int = int(price_std_dev * 10_000)
        self._host = host
        self._port = port
        self._stats = SimStats()
        # participant_id -> list of active tokens
        self._active_orders: dict[int, list[str]] = {}

    async def run(self, duration: float = 10.0) -> dict:
        tasks = [
            asyncio.create_task(self._participant_loop(i, duration))
            for i in range(self.num_participants)
        ]
        await asyncio.gather(*tasks, return_exceptions=True)
        self._print_summary()
        return {
            'total_orders': self._stats.total_orders,
            'total_fills': self._stats.total_fills,
            'vwap': self._vwap(),
        }

    async def _participant_loop(self, participant_id: int, duration: float) -> None:
        client = OUCHClient(self._host, self._port)
        try:
            await client.connect()
        except OSError as e:
            logger.warning("Participant %d failed to connect: %s", participant_id, e)
            return

        self._active_orders[participant_id] = []
        delay = 1.0 / self.order_rate
        deadline = asyncio.get_event_loop().time() + duration

        # Start reading responses in background
        reader_task = asyncio.create_task(
            client.read_responses(duration=duration)
        )

        order_counter = 0
        while asyncio.get_event_loop().time() < deadline:
            roll = random.random()
            active = self._active_orders[participant_id]

            if roll < 0.60:
                # Limit order: price within ±2 std dev of mid
                side = random.choice(['B', 'S'])
                offset = int(random.gauss(0, self._price_std_dev))
                if side == 'B':
                    price = max(1, self._mid_price - abs(offset))
                else:
                    price = self._mid_price + abs(offset)
                # Snap to $0.01 grid
                price = (price // 100) * 100
                token = f"P{participant_id:02d}O{order_counter:05d}"
                qty = random.randint(10, 500)
                await client.enter_order(token, side, qty, 'AAPL', price)
                active.append(token)
                self._stats.total_orders += 1
                order_counter += 1

            elif roll < 0.90:
                # Aggressive: cross the spread to guarantee a fill
                side = random.choice(['B', 'S'])
                if side == 'B':
                    price = self._mid_price + self._price_std_dev * 3
                else:
                    price = max(1, self._mid_price - self._price_std_dev * 3)
                price = (price // 100) * 100
                token = f"P{participant_id:02d}O{order_counter:05d}"
                qty = random.randint(10, 200)
                await client.enter_order(token, side, qty, 'AAPL', price)
                active.append(token)
                self._stats.total_orders += 1
                order_counter += 1

            else:
                # Cancel a random active order
                if active:
                    token = random.choice(active)
                    await client.cancel_order(token, 0)

            await asyncio.sleep(delay)

        reader_task.cancel()
        await client.disconnect()

    def _vwap(self) -> float:
        prices = self._stats.fill_prices
        if not prices:
            return 0.0
        return sum(prices) / len(prices) / 10_000

    def _print_summary(self) -> None:
        print("\n" + "=" * 50)
        print("SIMULATION SUMMARY")
        print(f"  Total orders sent : {self._stats.total_orders}")
        print(f"  Total fills       : {self._stats.total_fills}")
        print(f"  VWAP              : ${self._vwap():.4f}")
        print("=" * 50)
```

- [ ] **Step 2: Commit**

```bash
git add simulator/market_sim.py
git commit -m "feat: random market simulator with N participant coroutines"
```

---

## Task 12: main.py — Wire Everything Together

**Files:**
- Create: `main.py`

**Interfaces:**
- Consumes: all modules
- Produces: `python main.py [--simulate] [--display]`

- [ ] **Step 1: Implement main.py**

```python
"""Entry point: starts the OUCH gateway, ITCH publisher, and optionally
the market simulator and live book display as concurrent asyncio tasks.
"""
from __future__ import annotations
import argparse
import asyncio
import logging
import signal
import sys

from core.events import EventBus
from core.order_book import OrderBook
from gateway.server import OrderGateway
from market_data.publisher import ITCHPublisher
from client.itch_listener import ITCHListener
from simulator.market_sim import MarketSimulator

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)-7s %(name)s - %(message)s',
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)

SYMBOL = 'AAPL    '


async def main(simulate: bool, display: bool) -> None:
    event_bus = EventBus()
    order_book = OrderBook(symbol=SYMBOL, event_bus=event_bus)

    publisher = ITCHPublisher(event_bus=event_bus)
    publisher.start()

    gateway = OrderGateway(order_book=order_book, event_bus=event_bus)

    tasks: list[asyncio.Task] = [
        asyncio.create_task(gateway.start(), name='gateway'),
    ]

    if display:
        listener = ITCHListener(symbol='AAPL')
        tasks.append(asyncio.create_task(listener.run(), name='itch-listener'))

    if simulate:
        sim = MarketSimulator(
            num_participants=5,
            order_rate_per_second=10,
            initial_mid_price=185.00,
            price_std_dev=0.05,
        )
        # Give gateway a moment to start
        await asyncio.sleep(0.2)
        tasks.append(asyncio.create_task(sim.run(duration=15.0), name='simulator'))

    loop = asyncio.get_event_loop()

    def _shutdown(signum, frame):
        logger.info("Received signal %d, shutting down...", signum)
        for task in tasks:
            task.cancel()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    try:
        await asyncio.gather(*tasks, return_exceptions=True)
    except asyncio.CancelledError:
        pass
    logger.info("Shutdown complete.")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='NASDAQ Order Book Simulator')
    parser.add_argument('--simulate', action='store_true',
                        help='Run the random market simulator')
    parser.add_argument('--display', action='store_true',
                        help='Show live ASCII order book (requires display terminal)')
    args = parser.parse_args()
    asyncio.run(main(args.simulate, args.display))
```

- [ ] **Step 2: Smoke test**

```bash
timeout 3 python main.py || true
```
Expected: starts without error, prints gateway log line, exits after 3s.

```bash
timeout 5 python main.py --simulate || true
```
Expected: gateway starts, simulator connects, fills appear in output.

- [ ] **Step 3: Commit**

```bash
git add main.py
git commit -m "feat: main entry point with asyncio.gather over all services"
```

---

## Task 13: Full Test Suite Polish

**Files:**
- Modify: `tests/test_order_book.py` (ensure all spec-required cases present)
- Modify: `tests/test_ouch.py` (two-message framing test)
- Modify: `tests/test_itch.py` (final coverage)

**Interfaces:**
- Consumes: all modules
- Produces: `pytest` clean run across all test files

- [ ] **Step 1: Add framing test to test_ouch.py**

Append to `tests/test_ouch.py`:
```python
class TestFramingConcatenated:
    def test_parse_two_messages_in_sequence(self):
        """Simulate reading two Enter Order messages back-to-back."""
        token1 = _pad_token('ORDER001')
        token2 = _pad_token('ORDER002')
        msg1 = struct.pack('>14scI8sII', token1, b'B', 100, _pad_symbol('AAPL'), 1851500, 0)
        msg2 = struct.pack('>14scI8sII', token2, b'S', 200, _pad_symbol('MSFT'), 2000000, 0)
        buffer = msg1 + msg2

        # Simulate the framing: first read 35 bytes for msg1
        parsed1 = parse_enter_order(buffer[:35])
        parsed2 = parse_enter_order(buffer[35:70])

        assert parsed1.token == token1
        assert parsed2.token == token2
        assert parsed1.side == b'B'
        assert parsed2.side == b'S'
```

- [ ] **Step 2: Run full test suite**

```bash
pytest tests/ -v --tb=short
```
Expected: all tests PASS, 0 failures.

- [ ] **Step 3: Final commit**

```bash
git add tests/
git commit -m "test: complete test suite for order book, OUCH, and ITCH"
```

---

## Self-Review Checklist

### Spec Coverage

| Requirement | Task |
|-------------|------|
| Order dataclass with `.remaining` property | Task 2 |
| Trade, PriceLevel, BookSnapshot | Task 2 |
| SortedDict for bids/asks | Task 4 |
| Negated bid keys for highest-first ordering | Task 4 |
| `_orders` dict for O(1) cancel | Task 4 |
| add_order, cancel_order, replace_order | Task 4 |
| best_bid, best_ask, spread, snapshot | Task 4 |
| Price-time priority matching | Task 4 |
| Trade at passive price | Task 4 |
| EventBus subscribe/publish | Task 3 |
| OrderAdded/Cancelled/Executed/Replaced events | Task 3 |
| OUCH Enter/Cancel/Replace inbound parsing | Task 5 |
| OUCH Accepted/Rejected/Executed/Cancelled/Replaced outbound | Task 5 |
| 1-byte type dispatch table + readexactly | Task 6 |
| asyncio TCP server on 127.0.0.1:9100 | Task 6 |
| ClientSession with token_to_order_id | Task 6 |
| Validation: duplicate, invalid side/price/qty | Task 6 |
| Accepted before match (NASDAQ behaviour) | Task 6 |
| One Executed per partial fill | Task 6 |
| ITCH System Event, Add, Exec, Cancel, Replace, Trade | Task 7 |
| 2-byte length prefix on all ITCH messages | Task 7 |
| UDP multicast 239.0.0.1:9200 TTL=1 | Task 8 |
| Monotonic sequence number prepended to UDP payload | Task 8 |
| OUCHClient enter/cancel/replace | Task 9 |
| Trade blotter output | Task 9 |
| ITCH listener joins multicast, checks seq gaps | Task 10 |
| Local book reconstruction from ITCH feed | Task 10 |
| ASCII order book display | Task 10 |
| MarketSimulator N participants, configurable rate | Task 11 |
| 60/30/10 order mix | Task 11 |
| Price from normal distribution | Task 11 |
| Summary: total orders, trades, VWAP | Task 11 |
| asyncio.gather all services | Task 12 |
| SIGINT graceful shutdown | Task 12 |
| test_order_book.py: price-time priority | Task 4 |
| test_order_book.py: partial fill across levels | Task 4 |
| test_order_book.py: cancel removes from book | Task 4 |
| test_order_book.py: replace loses queue position | Task 4 |
| test_order_book.py: empty book spread=None | Task 4 |
| test_order_book.py: trade at passive price | Task 4 |
| test_ouch.py: round-trip all message types | Task 5 |
| test_ouch.py: two-message framing | Task 13 |
| test_itch.py: all types correct byte length | Task 7 |
| test_itch.py: sequence numbers increment | Task 8 |
| test_itch.py: length prefix matches payload | Task 7 |

### Known Gaps to Fix During Implementation

1. **Publisher symbol lookup**: `_on_order_added` uses `order_id` as a proxy for symbol. The `OrderBook` should pass symbol info through `OrderAdded` event, or the publisher should hold a reference to the book. Cleanest fix: add `symbol: str` field to `OrderAdded` event in Task 3 and emit it in `OrderBook.add_order` in Task 4.

2. **Replace session tracking**: In `session.py _handle_replace`, the new order_id lookup via `list(self.order_book._orders.keys())[-1]` is fragile. Better fix: have `replace_order` return the new `Order` object directly, or return the new `order_id`. Update the `replace_order` signature in Task 4 to return `tuple[bool, list[Trade], str]` (bool, trades, new_order_id).

3. **ITCH listener body slice sizes**: The `_dispatch` slices assume exact offsets. Double-check against ITCH formats (body = payload after type byte):
   - Add Order body: ts(8)+ref(8)+side(1)+qty(4)+sym(8)+px(4) = 33 bytes ✓
   - Order Executed body: ts(8)+ref(8)+qty(4)+match(8) = 28 bytes ✓
   - Order Cancelled body: ts(8)+ref(8)+qty(4) = 20 bytes ✓
   - Order Replaced body: ts(8)+old(8)+new(8)+qty(4)+px(4) = 32 bytes ✓

4. **Simulator fill tracking**: `MarketSimulator._stats.total_fills` is never incremented since fills come back asynchronously from the OUCH client. Wire `client._fills` post-run to update stats, or count from the response reader.
