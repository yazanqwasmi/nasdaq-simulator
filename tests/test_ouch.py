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
