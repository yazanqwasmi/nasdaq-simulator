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
