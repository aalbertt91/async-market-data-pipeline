# ==============================================================================
# STANDARD LIBRARY IMPORTS (Python's Built-in Modules)
# ==============================================================================
import queue
import asyncio  # Core library for managing async tasks, queues, and loops
import os  # Used for operating system interactions (reading paths/env)
import sys  # Provides system-specific parameters and functions (signal processing)
from pathlib import Path  # Object-oriented file system paths for tracking directories
from datetime import datetime  # Crucial for timestamping time-series financial data

# ==============================================================================
# THIRD-PARTY LIBRARY IMPORTS (Installed via requirements.txt)
# ==============================================================================
import asyncpg  # High-performance, non-blocking PostgreSQL driver
import websockets  # Used for establishing real-time data connection with exchange
import pandas as pd  # Alias 'pd' is standard for data manipulation and analysis
from loguru import logger  # Modern, structured, and color-coded logging utility
from dotenv import load_dotenv  # Loads environment variables from a .env file


class IngestionEngine:
    """Core engine responsible for streaming market data and managing DB writes."""

    def __init__(self) -> None:
        """Initializes the engine state and reserves placeholders."""
        # Initialize the database connection pool placeholder as empty
        self.pool = None
        # Handle to track the background keep-alive task
        self.keep_alive_task = None
        # Flag to control infinite loops and ensure a graceful shutdown
        self.is_running = True

    async def initialize_database(self) -> None:
        """Establishes the connection pool and creates optimized database schemas."""
        if self.pool is not None:
            logger.warning("Database connection pool is already running.")
            return

        try:
            logger.info("Initializing high-performance PostgreSQL connection pool...")

            # 1. Establish the asynchronous database connection pool
            self.pool = await asyncpg.create_pool(
                dsn=settings.DATABASE_URL,
                min_size=settings.DB_MIN_SIZE,
                max_size=settings.DB_MAX_SIZE,
                command_timeout=60.0,
            )

            # 2. Acquire a temporary connection from the pool to create tables and indexes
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

                    -- Establish a composite B-Tree index optimized for time-series lookups
                    CREATE INDEX IF NOT EXISTS idx_ticks_timestamp_symbol 
                    ON ticks (timestamp DESC, symbol);
                """)

            logger.success(
                "PostgreSQL connection pool and schema established successfully."
            )

            # 3. Start the background Keep-Alive task
            # The asyncio.create_task schedules it to run concurrently in the background
            self.is_running = True
            self.keep_alive_task = asyncio.create_task(
                self.monitor_database_connection()
            )

        except Exception as e:
            logger.error(f"Failed to initialize database infrastructure: {e}")
            raise e

    async def monitor_database_connection(self) -> None:
        """Background task that acts as our 'Keep-Alive' monitor to check connection health."""
        logger.info("Database connection 'Keep-Alive' monitor started.")

        while self.is_running:
            try:
                # Sleep for 20 seconds between health checks to prevent network congestion
                await asyncio.sleep(20)

                if self.pool is not None:
                    # Acquire a temporary connection with a strict timeout to ping the database
                    async with self.pool.acquire(timeout=5.0) as conn:
                        # Execute a lightweight query to verify the connection is active
                        await conn.execute("SELECT 1;")

                    # Log at debug level to avoid cluttering the standard console output
                    logger.debug("Database Keep-Alive check: Connection is healthy.")

            except (
                asyncpg.InterfaceError,
                asyncpg.InternalClientError,
                asyncio.TimeoutError,
            ) as e:
                logger.warning(
                    f"Database connection lost or timeout detected! Error: {e}"
                )
                # Connection is broken! Trigger the reconnection recovery protocol.
                await self.reconnect_database()

            except Exception as e:
                # Catch unexpected failures to prevent the background task from crashing entirely
                logger.error(f"Unexpected error in Keep-Alive monitor: {e}")

    async def reconnect_database(self) -> None:
        """Attempts to safely rebuild the connection pool using exponential backoff."""
        logger.info("Starting database reconnection protocol...")

        # 1. Cleanly close the broken connection pool before establishing a new one
        if self.pool is not None:
            try:
                await self.pool.close()
            except Exception:
                pass  # Ignore exceptions since the pool is already in a failed state
            self.pool = None

        # 2. Reconnection loop using an Exponential Backoff strategy
        attempt = 1
        delay = 2.0  # Start with an initial delay of 2.0 seconds
        max_delay = 60.0  # Caps the maximum delay interval at 60.0 seconds

        while self.is_running and self.pool is None:
            logger.info(f"Reconnection attempt #{attempt} in {delay} seconds...")
            await asyncio.sleep(delay)

            try:
                # Attempt to rebuild a clean connection pool from scratch
                self.pool = await asyncpg.create_pool(
                    dsn=settings.DATABASE_URL,
                    min_size=settings.DB_MIN_SIZE,
                    max_size=settings.DB_MAX_SIZE,
                    command_timeout=60.0,
                )
                logger.success(
                    "Database reconnected successfully! Connection pool is rebuilt."
                )
                break  # Exit the reconnection loop upon success

            except Exception as e:
                logger.error(f"Reconnection attempt #{attempt} failed: {e}")
                attempt += 1
                # Double the delay with each failed attempt, up to the maximum limit
                delay = min(delay * 2, max_delay)queue
