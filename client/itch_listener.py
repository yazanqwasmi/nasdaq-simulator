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
_EXEC_FMT = '>QQIQ'              # ts, ref, qty, match (after type byte)
_CANCEL_FMT = '>QQI'             # ts, ref, qty (after type byte)
_REPLACE_FMT = '>QQQII'          # ts, old_ref, new_ref, qty, px (after type byte)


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
        if old_ref not in self._orders:
            return
        old_price, old_qty, side = self._orders.pop(old_ref)
        if side == 'B':
            self._bids[old_price] = max(0, self._bids.get(old_price, 0) - old_qty)
        else:
            self._asks[old_price] = max(0, self._asks.get(old_price, 0) - old_qty)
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
        loop = asyncio.get_running_loop()
        logger.info("ITCH listener joined %s:%d", self._mcast_group, self._port)

        while True:
            try:
                data = await loop.sock_recv(sock, 65535)
                self._handle_datagram(data)
            except asyncio.CancelledError:
                raise
            except (struct.error, OSError) as exc:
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
