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
