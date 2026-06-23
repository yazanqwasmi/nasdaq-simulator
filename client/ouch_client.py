"""Async OUCH 4.2 TCP client for testing and simulation."""
from __future__ import annotations
import asyncio
import struct
import logging
from typing import Optional

logger = logging.getLogger(__name__)

# Outbound (we send): Enter, Cancel, Replace
_ENTER_FMT = '>c14scI8sII'
_CANCEL_FMT = '>c14sI'
_REPLACE_FMT = '>c14s14sII'

# Inbound (we receive): sizes after the type byte
_INBOUND_SIZES = {
    b'A': 39,   # Accepted: token(14)+side(1)+shares(4)+symbol(8)+price(4)+order_ref(8)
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
    """Pad a string to fixed width and encode as bytes."""
    return s.encode().ljust(width)[:width]


class OUCHClient:
    """Async OUCH 4.2 TCP client for order submission and response handling.

    Provides methods to connect to an OUCH gateway, send orders (enter, cancel, replace),
    and read inbound messages (accepted, rejected, executed, cancelled, replaced).
    """

    def __init__(self, host: str = '127.0.0.1', port: int = 9100) -> None:
        """Initialize OUCH client.

        Args:
            host: Gateway host (default: '127.0.0.1')
            port: Gateway port (default: 9100)
        """
        self.host = host
        self.port = port
        self._reader: Optional[asyncio.StreamReader] = None
        self._writer: Optional[asyncio.StreamWriter] = None
        self._fills: list[dict] = []

    async def connect(self) -> None:
        """Connect to OUCH gateway."""
        self._reader, self._writer = await asyncio.open_connection(self.host, self.port)
        logger.info("Connected to OUCH gateway %s:%d", self.host, self.port)

    async def enter_order(
        self, token: str, side: str, shares: int, symbol: str,
        price: int, tif: int = 0
    ) -> None:
        """Send Enter Order message.

        Args:
            token: 14-char order token
            side: 'B' (buy) or 'S' (sell)
            shares: Order size
            symbol: 8-char stock symbol
            price: Price (integer cents, e.g., 1851500 = $185.15)
            tif: Time in force (default 0)
        """
        msg = struct.pack(
            _ENTER_FMT,
            b'O', _pad(token, 14), side.encode()[:1], shares,
            _pad(symbol, 8), price, tif,
        )
        assert self._writer is not None
        self._writer.write(msg)
        await self._writer.drain()

    async def cancel_order(self, token: str, shares: int) -> None:
        """Send Cancel Order message.

        Args:
            token: 14-char order token
            shares: Shares to cancel
        """
        msg = struct.pack(_CANCEL_FMT, b'X', _pad(token, 14), shares)
        assert self._writer is not None
        self._writer.write(msg)
        await self._writer.drain()

    async def replace_order(
        self, existing_token: str, new_token: str, shares: int, price: int
    ) -> None:
        """Send Replace Order message.

        Args:
            existing_token: 14-char token of order to replace
            new_token: 14-char token for new order
            shares: New order size
            price: New price (integer cents)
        """
        msg = struct.pack(
            _REPLACE_FMT,
            b'U', _pad(existing_token, 14), _pad(new_token, 14), shares, price,
        )
        assert self._writer is not None
        self._writer.write(msg)
        await self._writer.drain()

    async def read_responses(self, duration: float = 5.0) -> None:
        """Read inbound messages for specified duration, printing trade blotter.

        Reads OUCH response messages (Accepted, Rejected, Executed, Cancelled, Replaced)
        for `duration` seconds. Prints human-readable output for each message type.

        Args:
            duration: How long to listen for messages (in seconds)
        """
        assert self._reader is not None
        deadline = asyncio.get_running_loop().time() + duration
        while asyncio.get_running_loop().time() < deadline:
            try:
                type_byte = await asyncio.wait_for(
                    self._reader.readexactly(1), timeout=0.1
                )
            except asyncio.TimeoutError:
                continue
            except asyncio.IncompleteReadError:
                break

            remaining = _INBOUND_SIZES.get(type_byte)
            if remaining is None:
                logger.warning("Unknown OUCH type %r — closing connection", type_byte)
                break
            payload = await self._reader.readexactly(remaining)
            self._handle_inbound(type_byte, payload)

    def _handle_inbound(self, msg_type: bytes, payload: bytes) -> None:
        """Handle inbound message and print human-readable output.

        Args:
            msg_type: Single-byte message type (A, J, E, C, R)
            payload: Message payload (all bytes after type byte)
        """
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
            self._fills.append({
                'token': token,
                'qty': exec_shares,
                'price': exec_price,
                'match_id': match_id,
            })
            print(
                f"[FILL] token={token.decode().strip()} "
                f"qty={exec_shares} price=${exec_price/10000:.4f} "
                f"match_id={match_id}"
            )
        elif msg_type == b'J':
            token, reason = struct.unpack(_REJECTED_PAYLOAD_FMT, payload)
            logger.warning(
                "[REJECTED] token=%s reason=%s",
                token.decode().strip(), reason.decode()
            )
        elif msg_type == b'C':
            token, shares, reason = struct.unpack(_CANCELLED_PAYLOAD_FMT, payload)
            logger.info(
                "[CANCELLED] token=%s shares=%d reason=%s",
                token.decode().strip(), shares, reason.decode()
            )
        elif msg_type == b'R':
            old_tok, new_tok, shares, price = struct.unpack(_REPLACED_PAYLOAD_FMT, payload)
            logger.info(
                "[REPLACED] old=%s new=%s qty=%d price=$%.4f",
                old_tok.decode().strip(), new_tok.decode().strip(),
                shares, price / 10000
            )

    async def disconnect(self) -> None:
        """Close connection to OUCH gateway."""
        if self._writer:
            self._writer.close()
            await self._writer.wait_closed()
