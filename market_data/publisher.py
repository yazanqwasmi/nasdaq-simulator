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
        symbol = evt.symbol.encode().ljust(8)[:8]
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
            side=evt.aggressor_side.encode(),
            shares=evt.quantity,
            symbol=b'        ',
            price=evt.price,
        ))

    def _on_order_cancelled(self, evt: OrderCancelled) -> None:
        order_ref = abs(hash(evt.order_id)) & 0xFFFFFFFFFFFFFFFF
        self._send(pack_order_cancelled(
            timestamp=time.time_ns(),
            order_ref=order_ref,
            cancelled_shares=evt.cancelled_shares,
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
