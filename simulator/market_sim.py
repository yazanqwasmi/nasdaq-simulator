"""Random order flow generator for stress-testing the simulator.

Each participant is an independent asyncio task that sends OUCH orders.
Mix: 60% limit orders, 30% aggressive (crossing), 10% cancels.
"""
from __future__ import annotations
import asyncio
import logging
import random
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
        self._stats_lock = asyncio.Lock()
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
        deadline = asyncio.get_running_loop().time() + duration

        # Start reading responses in background
        reader_task = asyncio.create_task(
            client.read_responses(duration=duration)
        )

        order_counter = 0
        while asyncio.get_running_loop().time() < deadline:
            roll = random.random()
            active = self._active_orders[participant_id]

            if roll < 0.60:
                # Limit order: price within ±2 std dev of mid
                side = random.choice(['B', 'S'])
                offset = int(random.gauss(0, self._price_std_dev))
                if side == 'B':
                    price = max(1, self._mid_price - abs(offset))
                else:
                    price = max(1, self._mid_price + abs(offset))
                # Snap to $0.01 grid
                price = (price // 100) * 100
                token = f"P{participant_id:02d}O{order_counter:05d}"
                qty = random.randint(10, 500)
                await client.enter_order(token, side, qty, 'AAPL', price)
                active.append(token)
                async with self._stats_lock:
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
                async with self._stats_lock:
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

        # Collect fills from this participant and update shared stats
        async with self._stats_lock:
            for fill in client._fills:
                self._stats.fill_prices.append(fill['price'])
                self._stats.total_fills += fill['qty']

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
