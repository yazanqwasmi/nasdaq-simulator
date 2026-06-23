"""Async TCP server that accepts OUCH connections and routes them to ClientSession."""
from __future__ import annotations
import asyncio
import logging

from core.events import EventBus
from core.order_book import OrderBook
from gateway.session import ClientSession

logger = logging.getLogger(__name__)


class OrderGateway:
    """Wraps asyncio.start_server; creates one ClientSession per connection."""

    def __init__(
        self,
        order_book: OrderBook,
        event_bus: EventBus,
        host: str = '127.0.0.1',
        port: int = 9100,
    ) -> None:
        self.order_book = order_book
        self.event_bus = event_bus
        self.host = host
        self.port = port

    async def start(self) -> None:
        """Bind to host:port and serve OUCH clients until cancelled."""
        server = await asyncio.start_server(
            self._handle_client, self.host, self.port
        )
        logger.info("OUCH gateway listening on %s:%d", self.host, self.port)
        async with server:
            await server.serve_forever()

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Callback invoked by asyncio for each new TCP connection."""
        session = ClientSession(reader, writer, self.order_book, self.event_bus)
        await session.run()
