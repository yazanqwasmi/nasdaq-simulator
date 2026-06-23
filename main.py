"""Entry point: starts the OUCH gateway, ITCH publisher, and optionally
the market simulator and live book display as concurrent asyncio tasks.
"""
from __future__ import annotations
import argparse
import asyncio
import logging
import signal
import sys

from core.events import EventBus
from core.order_book import OrderBook
from gateway.server import OrderGateway
from market_data.publisher import ITCHPublisher
from client.itch_listener import ITCHListener
from simulator.market_sim import MarketSimulator

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)-7s %(name)s - %(message)s',
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)

SYMBOL = 'AAPL    '


async def main(simulate: bool, display: bool) -> None:
    event_bus = EventBus()
    order_book = OrderBook(symbol=SYMBOL, event_bus=event_bus)

    publisher = ITCHPublisher(event_bus=event_bus)
    publisher.start()

    gateway = OrderGateway(order_book=order_book, event_bus=event_bus)

    tasks: list[asyncio.Task] = [
        asyncio.create_task(gateway.start(), name='gateway'),
    ]

    if display:
        listener = ITCHListener(symbol='AAPL')
        tasks.append(asyncio.create_task(listener.run(), name='itch-listener'))

    if simulate:
        sim = MarketSimulator(
            num_participants=5,
            order_rate_per_second=10,
            initial_mid_price=185.00,
            price_std_dev=0.05,
        )
        # Give gateway a moment to start
        await asyncio.sleep(0.2)
        tasks.append(asyncio.create_task(sim.run(duration=15.0), name='simulator'))

    loop = asyncio.get_event_loop()

    def _shutdown(signum, frame):
        logger.info("Received signal %d, shutting down...", signum)
        for task in tasks:
            task.cancel()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    try:
        await asyncio.gather(*tasks, return_exceptions=True)
    except asyncio.CancelledError:
        pass
    logger.info("Shutdown complete.")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='NASDAQ Order Book Simulator')
    parser.add_argument('--simulate', action='store_true',
                        help='Run the random market simulator')
    parser.add_argument('--display', action='store_true',
                        help='Show live ASCII order book (requires display terminal)')
    args = parser.parse_args()
    asyncio.run(main(args.simulate, args.display))
