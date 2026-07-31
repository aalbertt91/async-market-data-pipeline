# ==============================================================================
# STANDARD LIBRARY IMPORTS
# ==============================================================================
import asyncio
from datetime import datetime, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import signal
import sys
from typing import Optional

# ==============================================================================
# THIRD-PARTY LIBRARY IMPORTS
# ==============================================================================
import asyncpg
from dotenv import load_dotenv
import jsonschema
from loguru import logger
import pandas as pd
import websockets

# Local project imports
from config.settings import BINANCE_TRADE_SCHEMA, settings
from src.alert_service import save_alerts_bulk
from src.metrics import RealTimeMetricsCalculator


class IngestionEngine:
    """Core engine responsible for streaming market data and managing DB writes."""

    def __init__(
        self, db_url: str = settings.DATABASE_URL, queue_maxsize: int = 10000
    ) -> None:
        """Initializes the engine state and reserves placeholders."""
        self.db_url = db_url
        self.pool: Optional[asyncpg.Pool] = None
        self.keep_alive_task: Optional[asyncio.Task] = None
        self.consumer_task: Optional[asyncio.Task] = None
        self.is_running: bool = True
        self.metrics_calculator = RealTimeMetricsCalculator(window_seconds=60)

        # Bounded Queue for async backpressure
        self.trade_queue: asyncio.Queue = asyncio.Queue(maxsize=queue_maxsize)
        self._background_tasks = set()

    async def initialize_database(self) -> None:
        """Establishes the connection pool and creates optimized database schemas."""
        if self.pool is not None:
            logger.warning("Database connection pool is already running.")
            return

        try:
            logger.info("Initializing high-performance PostgreSQL connection pool...")

            self.pool = await asyncpg.create_pool(
                dsn=self.db_url,  # FIXED: Uses self.db_url instead of hardcoded config
                min_size=settings.DB_MIN_SIZE,
                max_size=settings.DB_MAX_SIZE,
                command_timeout=60.0,
            )

            async with self.pool.acquire() as connection:
                logger.info("Creating optimized 'ticks' table and B-Tree indexes...")

                await connection.execute("""
                    CREATE TABLE IF NOT EXISTS ticks (
                        id BIGSERIAL PRIMARY KEY,
                        symbol VARCHAR(20) NOT NULL,
                        price NUMERIC(16, 8) NOT NULL,
                        quantity NUMERIC(16, 8) NOT NULL,
                        timestamp TIMESTAMP WITH TIME ZONE NOT NULL
                    );

                    CREATE INDEX IF NOT EXISTS idx_ticks_timestamp_symbol 
                    ON ticks (timestamp DESC, symbol);
                """)

            logger.success(
                "PostgreSQL connection pool and schema established successfully."
            )

            self.is_running = True
            self.keep_alive_task = asyncio.create_task(
                self.monitor_database_connection()
            )

        except Exception as e:
            logger.error(f"Failed to initialize database infrastructure: {e}")
            raise e

    async def monitor_database_connection(self) -> None:
        """Background task that acts as keep-alive monitor for connection health."""
        logger.info("Database connection 'Keep-Alive' monitor started.")

        while self.is_running:
            try:
                await asyncio.sleep(20)

                if self.pool is not None:
                    async with self.pool.acquire(timeout=5.0) as conn:
                        await conn.execute("SELECT 1;")

                    logger.debug("Database Keep-Alive check: Connection is healthy.")

            except (
                asyncpg.InterfaceError,
                asyncpg.InternalClientError,
                asyncio.TimeoutError,
            ) as e:
                logger.warning(
                    f"Database connection lost or timeout detected! Error: {e}"
                )
                await self.reconnect_database()

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Unexpected error in Keep-Alive monitor: {e}")

    async def reconnect_database(self) -> None:
        """Attempts to safely rebuild the connection pool using exponential backoff."""
        logger.info("Starting database reconnection protocol...")

        if self.pool is not None:
            try:
                await self.pool.close()
            except Exception:
                pass
            self.pool = None

        attempt = 1
        delay = 2.0
        max_delay = 60.0

        while self.is_running and self.pool is None:
            logger.info(f"Reconnection attempt #{attempt} in {delay} seconds...")
            await asyncio.sleep(delay)

            try:
                self.pool = await asyncpg.create_pool(
                    dsn=self.db_url,  # FIXED: Uses self.db_url
                    min_size=settings.DB_MIN_SIZE,
                    max_size=settings.DB_MAX_SIZE,
                    command_timeout=60.0,
                )
                logger.success(
                    "Database reconnected successfully! Connection pool is rebuilt."
                )
                break

            except Exception as e:
                logger.error(f"Reconnection attempt #{attempt} failed: {e}")
                attempt += 1
                delay = min(delay * 2, max_delay)

    def _parse_and_validate_trade(self, raw_message: str) -> dict | None:
        """Parses raw JSON and validates schema with precise Decimal types."""
        try:
            trade_data = json.loads(raw_message)

            jsonschema.validate(instance=trade_data, schema=BINANCE_TRADE_SCHEMA)

            symbol = trade_data.get("s")
            price_str = trade_data.get("p")
            quantity_str = trade_data.get("q")
            event_time = trade_data.get("T") or trade_data.get("E")

            if not all([symbol, price_str, quantity_str, event_time]):
                logger.warning(
                    f"Malformed data packet dropped. Missing critical fields: {trade_data}"
                )
                return None

            # FIXED: Uses Decimal instead of float for financial accuracy
            parsed_trade = {
                "symbol": str(symbol),
                "price": Decimal(str(price_str)),
                "quantity": Decimal(str(quantity_str)),
                "timestamp": datetime.fromtimestamp(
                    event_time / 1000.0, tz=timezone.utc
                ),
            }

            return parsed_trade

        except json.JSONDecodeError as e:
            logger.error(f"Failed to decode raw JSON stream message: {e}")
            return None
        except jsonschema.ValidationError as err:
            logger.warning(f"Invalid trade message structure received: {err.message}")
            return None
        except Exception as e:
            logger.error(f"Data conversion error during validation: {e}")
            return None

    async def stream_market_data(self) -> None:
        """Connects to WebSocket stream with exponential backoff recovery."""
        websocket_url = "wss://stream.binance.com:9443/ws/btcusdt@trade"

        attempt = 1
        delay = 1.0
        max_delay = 60.0

        while self.is_running:
            try:
                logger.info(
                    f"Connecting to WebSocket endpoint (Attempt #{attempt}): {websocket_url}"
                )

                async with websockets.connect(websocket_url) as websocket:
                    logger.success(
                        "WebSocket connection established successfully. Listening for live streams..."
                    )

                    attempt = 1
                    delay = 1.0

                    while self.is_running:
                        raw_message = await websocket.recv()
                        await self.produce_trade_to_queue(raw_message)

            except (websockets.ConnectionClosed, Exception) as e:
                if not self.is_running:
                    break
                logger.warning(f"WebSocket connection lost or failed: {e}")
                logger.info(f"Retrying WebSocket connection in {delay} seconds...")
                await asyncio.sleep(delay)
                attempt += 1
                delay = min(delay * 2, max_delay)

    async def produce_trade_to_queue(self, raw_message: str) -> None:
        """Validates raw websocket trade message and pushes it to bounded queue."""
        try:
            parsed_trade = self._parse_and_validate_trade(raw_message)

            if parsed_trade:
                formatted_trade = (
                    parsed_trade["symbol"],
                    parsed_trade["price"],
                    parsed_trade["quantity"],
                    parsed_trade["timestamp"],
                )

                await self.trade_queue.put(formatted_trade)

        except Exception as e:
            logger.error(f"Unexpected error producing trade to queue: {e}")

    async def consume_and_bulk_insert(self) -> None:
        """Continuously pulls trades from queue, computes metrics, and bulk inserts to DB."""
        logger.info(
            "Background Consumer started. Listening for queued trades for Bulk Insert..."
        )

        batch = []
        batch_size_limit = 100
        timeout_seconds = 1.0

        while self.is_running or not self.trade_queue.empty():
            try:
                trade = await asyncio.wait_for(
                    self.trade_queue.get(), timeout=timeout_seconds
                )

                try:
                    trade_tuple = (
                        trade
                        if isinstance(trade, tuple)
                        else (
                            trade["symbol"],
                            trade["price"],
                            trade["quantity"],
                            trade["timestamp"],
                        )
                    )

                    symbol, price, quantity, timestamp = trade_tuple

                    # Metrics & Alerts calculation
                    self.metrics_calculator.add_trade(
                        price=float(price), volume=float(quantity), timestamp=timestamp
                    )

                    alerts = self.metrics_calculator.check_alerts(
                        current_price=float(price), symbol=symbol
                    )

                    if alerts and self.pool:
                        try:
                            async with self.pool.acquire() as conn:
                                await save_alerts_bulk(conn, alerts)
                                logger.warning(
                                    f"Triggered and stored {len(alerts)} alert(s) for symbol {symbol}!"
                                )
                        except Exception as alert_err:
                            logger.error(f"Failed to persist alerts to DB: {alert_err}")

                    batch.append(trade_tuple)

                finally:
                    # FIXED: Mark task done after successfully appending to batch
                    self.trade_queue.task_done()

                if len(batch) >= batch_size_limit:
                    await self._flush_batch_to_db(batch)
                    batch.clear()

            except asyncio.TimeoutError:
                if batch:
                    logger.debug(
                        f"Timeout reached ({timeout_seconds}s). Flushing {len(batch)} remaining items to DB."
                    )
                    await self._flush_batch_to_db(batch)
                    batch.clear()

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Unexpected error in Consumer loop: {e}")
                await asyncio.sleep(1)

        # Flush remaining batch items upon graceful shutdown
        if batch:
            logger.info(f"Engine stopping. Flushing final {len(batch)} items to DB.")
            await self._flush_batch_to_db(batch)
            batch.clear()

    async def _flush_batch_to_db(self, batch: list) -> None:
        """Executes asyncpg executemany query to persist batch safely."""
        if not self.pool or not batch:
            return

        try:
            async with self.pool.acquire() as conn:
                await conn.executemany(
                    """
                    INSERT INTO ticks (symbol, price, quantity, timestamp)
                    VALUES ($1, $2, $3, $4);
                    """,
                    batch,
                )
            logger.info(
                f"Successfully bulk inserted {len(batch)} trade records into 'ticks' table."
            )

        except Exception as e:
            logger.error(f"Failed to bulk insert batch into PostgreSQL: {e}")

    def setup_signal_handlers(self) -> None:
        """Attaches cross-platform signal handlers for graceful shutdown."""
        try:
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGINT, signal.SIGTERM):
                try:
                    # FIXED: Keeps task reference alive in set to prevent GC collection
                    task = loop.create_task(self.shutdown(sig))
                    self._background_tasks.add(task)
                    task.add_done_callback(self._background_tasks.discard)

                    loop.add_signal_handler(sig, lambda s=sig: task)
                    logger.info(f"Registered signal handler for {sig.name}")
                except NotImplementedError:
                    logger.warning(
                        f"Signal handling for {sig.name} is not supported on this platform."
                    )
        except Exception as e:
            logger.warning(f"Could not setup signal handlers: {e}")

    async def shutdown(self, sig: Optional[signal.Signals] = None) -> None:
        """Initiates graceful shutdown: drains queue, waits for consumer, closes DB pool."""
        if not self.is_running:
            return

        if sig:
            logger.warning(
                f"Received exit signal {sig.name}! Initiating Graceful Shutdown..."
            )
        else:
            logger.warning("Initiating Graceful Shutdown...")

        # Step 1: Stop accepting new trades
        self.is_running = False

        # Step 2: Cancel Keep-Alive task
        if self.keep_alive_task and not self.keep_alive_task.done():
            self.keep_alive_task.cancel()
            try:
                await self.keep_alive_task
            except asyncio.CancelledError:
                pass
            logger.info("Cancelled database keep-alive background task.")

        # Step 3: Wait for queue to drain fully
        remaining_items = self.trade_queue.qsize()
        if remaining_items > 0:
            logger.info(
                f"Draining queue: waiting for {remaining_items} remaining items..."
            )
            try:
                await asyncio.wait_for(self.trade_queue.join(), timeout=10.0)
                logger.success("All queued items processed.")
            except asyncio.TimeoutError:
                logger.error("Queue draining timed out!")

        # Step 4: FIXED - Wait for Consumer task to complete flushing BEFORE closing DB
        if self.consumer_task and not self.consumer_task.done():
            try:
                await asyncio.wait_for(self.consumer_task, timeout=5.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                pass

        # Step 5: Safely close DB Pool
        if self.pool is not None:
            logger.info("Closing database connection pool...")
            await self.pool.close()
            self.pool = None
            logger.success("Database connection pool closed successfully.")

        logger.success("Graceful shutdown process complete. Engine fully terminated.")
