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
    """Pack System Event message (type S).

    Args:
        timestamp: nanoseconds (uint64)
        event_code: single byte (e.g., b'O' for start of messages)

    Returns:
        2-byte length prefix + 10-byte payload
    """
    return _frame(struct.pack(_SYS_FMT, b'S', timestamp, event_code))


def pack_add_order(
    timestamp: int, order_ref: int, side: bytes, shares: int,
    symbol: bytes, price: int
) -> bytes:
    """Pack Add Order message (type A).

    Args:
        timestamp: nanoseconds (uint64)
        order_ref: unique order reference (uint64)
        side: b'B' for buy, b'S' for sell
        shares: order quantity (uint32)
        symbol: 8-byte symbol (e.g., b'AAPL    ')
        price: dollars × 10000 (int32)

    Returns:
        2-byte length prefix + 34-byte payload
    """
    return _frame(struct.pack(_ADD_FMT, b'A', timestamp, order_ref,
                               side, shares, symbol, price))


def pack_order_executed(
    timestamp: int, order_ref: int, executed_shares: int, match_id: int
) -> bytes:
    """Pack Order Executed message (type E).

    Args:
        timestamp: nanoseconds (uint64)
        order_ref: order reference (uint64)
        executed_shares: shares executed (uint32)
        match_id: trade identifier (uint64)

    Returns:
        2-byte length prefix + 29-byte payload
    """
    return _frame(struct.pack(_EXEC_FMT, b'E', timestamp, order_ref,
                               executed_shares, match_id))


def pack_order_cancelled(
    timestamp: int, order_ref: int, cancelled_shares: int
) -> bytes:
    """Pack Order Cancelled message (type X).

    Args:
        timestamp: nanoseconds (uint64)
        order_ref: order reference (uint64)
        cancelled_shares: shares cancelled (uint32)

    Returns:
        2-byte length prefix + 21-byte payload
    """
    return _frame(struct.pack(_CANCEL_FMT, b'X', timestamp, order_ref, cancelled_shares))


def pack_order_replaced(
    timestamp: int, old_ref: int, new_ref: int, shares: int, price: int
) -> bytes:
    """Pack Order Replaced message (type U).

    Args:
        timestamp: nanoseconds (uint64)
        old_ref: previous order reference (uint64)
        new_ref: new order reference (uint64)
        shares: new order quantity (uint32)
        price: new price in dollars × 10000 (int32)

    Returns:
        2-byte length prefix + 33-byte payload
    """
    return _frame(struct.pack(_REPLACE_FMT, b'U', timestamp, old_ref,
                               new_ref, shares, price))


def pack_trade(
    timestamp: int, match_id: int, side: bytes, shares: int,
    symbol: bytes, price: int
) -> bytes:
    """Pack Trade message (type P).

    Args:
        timestamp: nanoseconds (uint64)
        match_id: trade identifier (uint64)
        side: b'B' for buy, b'S' for sell
        shares: trade quantity (uint32)
        symbol: 8-byte symbol (e.g., b'AAPL    ')
        price: trade price in dollars × 10000 (int32)

    Returns:
        2-byte length prefix + 34-byte payload
    """
    return _frame(struct.pack(_TRADE_FMT, b'P', timestamp, match_id,
                               side, shares, symbol, price))
