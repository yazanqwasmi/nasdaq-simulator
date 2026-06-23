"""Per-connection OUCH session state and message dispatch."""
from __future__ import annotations
import asyncio
import logging
import time
from typing import Optional

from core.events import EventBus, OrderReplaced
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
        event_bus: EventBus,
    ) -> None:
        self.reader = reader
        self.writer = writer
        self.addr = writer.get_extra_info('peername')
        self.order_book = order_book
        self.event_bus = event_bus
        # token (bytes) -> order_id (str)
        self.token_to_order_id: dict[bytes, str] = {}

    async def run(self) -> None:
        """Read OUCH messages in a loop until the client disconnects."""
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
        """Route an inbound OUCH message to the appropriate handler."""
        if msg_type == b'O':
            await self._handle_enter(payload)
        elif msg_type == b'X':
            await self._handle_cancel(payload)
        elif msg_type == b'U':
            await self._handle_replace(payload)

    async def _handle_enter(self, payload: bytes) -> None:
        """Handle an Enter Order ('O') message."""
        msg = parse_enter_order(payload)
        token = msg.token

        # Validation
        if token in self.token_to_order_id:
            self._write(pack_rejected(token, b'D'))  # Duplicate token
            await self.writer.drain()
            return
        if msg.side not in (b'B', b'S'):
            self._write(pack_rejected(token, b'S'))  # Invalid side
            await self.writer.drain()
            return
        if msg.price <= 0:
            self._write(pack_rejected(token, b'P'))  # Invalid price
            await self.writer.drain()
            return
        if msg.shares <= 0:
            self._write(pack_rejected(token, b'Q'))  # Invalid quantity
            await self.writer.drain()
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

        # NASDAQ behaviour: send Accepted BEFORE triggering match
        self._write(pack_accepted(token, msg.side, msg.shares, msg.symbol,
                                   msg.price, order_ref))
        await self.writer.drain()

        trades = self.order_book.add_order(order)
        for trade in trades:
            self._write(pack_executed(token, trade.quantity, trade.price, trade.match_id))
        if trades:
            await self.writer.drain()

    async def _handle_cancel(self, payload: bytes) -> None:
        """Handle a Cancel Order ('X') message."""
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
        """Handle a Replace Order ('U') message.

        Subscribes a temporary callback to capture the new order_id published
        via OrderReplaced before calling replace_order.
        """
        msg = parse_replace_order(payload)
        order_id = self.token_to_order_id.get(msg.existing_token)
        if order_id is None:
            return

        # Capture the new order_id via a temporary EventBus subscription
        captured_new_id: list[str] = []

        def _on_replaced(event: OrderReplaced) -> None:
            if event.old_order_id == order_id:
                captured_new_id.append(event.new_order_id)

        self.event_bus.subscribe(OrderReplaced, _on_replaced)
        try:
            success, trades = self.order_book.replace_order(order_id, msg.shares, msg.price)
        finally:
            # Always unsubscribe to avoid leaking the callback
            subs = self.event_bus._subscribers.get(OrderReplaced, [])
            if _on_replaced in subs:
                subs.remove(_on_replaced)

        if not success:
            return

        self.token_to_order_id.pop(msg.existing_token, None)
        new_order_id = captured_new_id[0] if captured_new_id else order_id
        self.token_to_order_id[msg.new_token] = new_order_id

        self._write(pack_replaced(msg.existing_token, msg.new_token, msg.shares, msg.price))
        for trade in trades:
            self._write(pack_executed(msg.new_token, trade.quantity, trade.price, trade.match_id))
        await self.writer.drain()

    def _write(self, data: bytes) -> None:
        """Buffer bytes into the writer without flushing."""
        self.writer.write(data)
