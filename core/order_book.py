"""Price-time priority matching engine backed by SortedDict."""
from __future__ import annotations
import time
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
                symbol=order.symbol,
            ))
        return trades

    def cancel_order(self, order_id: str) -> bool:
        """Remove order from book. Returns False if order not found."""
        order = self._orders.pop(order_id, None)
        if order is None:
            return False
        self._remove_from_level(order)
        self._event_bus.publish(OrderCancelled(order_id=order_id, reason='user', cancelled_shares=order.remaining))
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

        ts = time.time_ns()
        new_id = f"{order_id}_r{ts}"
        new_order = Order(
            order_id=new_id,
            token=old_order.token,
            side=old_order.side,
            price=new_price,
            quantity=new_qty,
            filled=0,
            timestamp=ts,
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
        """Return the highest bid price, or None if no bids exist."""
        if not self._bids:
            return None
        return -self._bids.keys()[0]

    @property
    def best_ask(self) -> Optional[int]:
        """Return the lowest ask price, or None if no asks exist."""
        if not self._asks:
            return None
        return self._asks.keys()[0]

    @property
    def spread(self) -> Optional[int]:
        """Return best_ask - best_bid, or None if either side is empty."""
        if self.best_bid is None or self.best_ask is None:
            return None
        return self.best_ask - self.best_bid

    def snapshot(self) -> BookSnapshot:
        """Return a point-in-time snapshot of the order book."""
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
        """Match a buy order against resting asks."""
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
        """Match a sell order against resting bids."""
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
        """Fill the aggressor against all available orders at a price level."""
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
                aggressor_side=aggressor.side,
            ))

            if passive.remaining == 0:
                level.orders.popleft()
                self._orders.pop(passive.order_id, None)

            trades.append(trade)
        return trades

    def _rest_order(self, order: Order) -> None:
        """Place an order (or its remainder) onto the resting book."""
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
        """Remove a specific order from its price level."""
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
