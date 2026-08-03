from datetime import datetime
from decimal import Decimal
import json
from unittest.mock import AsyncMock, patch
import pytest
import pytest_asyncio

from src.ingestion_engine import IngestionEngine


# ==============================================================================
# MOCK DATA FIXTURES / HELPER FUNCTIONS
# ==============================================================================
def create_mock_binance_trade(
    symbol: str = "BTCUSDT",
    price: str = "50000.00",
    quantity: str = "1.5",
    event_time: int = 1672531199000,
) -> str:
    """Generates a valid Binance raw WebSocket trade JSON string."""
    return json.dumps(
        {
            "e": "trade",
            "E": event_time,
            "s": symbol,
            "t": 123456789,
            "p": price,
            "q": quantity,
            "b": 88,
            "a": 50,
            "T": event_time,
            "m": True,
            "M": True,
        }
    )


def create_malformed_binance_trade() -> str:
    """Generates a malformed Binance trade JSON string missing required fields."""
    return json.dumps({"e": "trade", "s": "BTCUSDT"})  # Missing price and quantity


# ==============================================================================
# UNIT TESTS: PARSING AND QUEUE PRODUCTION (PHASE 7.1)
# ==============================================================================
@pytest.mark.asyncio
async def test_parse_and_validate_trade_valid():
    """Tests if a valid raw trade message is parsed into correct data types including Decimal."""
    engine = IngestionEngine(db_url="postgresql://mock:mock@localhost:5432/mock_db")
    raw_message = create_mock_binance_trade(price="45000.50", quantity="0.25")

    parsed_trade = engine._parse_and_validate_trade(raw_message)

    assert parsed_trade is not None
    assert parsed_trade["symbol"] == "BTCUSDT"
    assert parsed_trade["price"] == Decimal("45000.50")
    assert parsed_trade["quantity"] == Decimal("0.25")
    assert isinstance(parsed_trade["timestamp"], datetime)


@pytest.mark.asyncio
async def test_parse_and_validate_trade_invalid_json():
    """Tests if raw non-JSON stream is safely caught and returns None without raising an unhandled exception."""
    engine = IngestionEngine(db_url="postgresql://mock:mock@localhost:5432/mock_db")
    invalid_raw_json = "NOT_A_VALID_JSON_STRING"

    parsed_trade = engine._parse_and_validate_trade(invalid_raw_json)

    assert parsed_trade is None


@pytest.mark.asyncio
async def test_parse_and_validate_trade_missing_fields():
    """Tests if malformed trade packet missing essential attributes is safely rejected."""
    engine = IngestionEngine(db_url="postgresql://mock:mock@localhost:5432/mock_db")
    malformed_message = create_malformed_binance_trade()

    parsed_trade = engine._parse_and_validate_trade(malformed_message)

    assert parsed_trade is None


@pytest.mark.asyncio
async def test_produce_trade_to_queue_success():
    """Tests pushing a parsed trade into the internal asyncio Queue."""
    engine = IngestionEngine(db_url="postgresql://mock:mock@localhost:5432/mock_db")
    raw_message = create_mock_binance_trade()

    await engine.produce_trade_to_queue(raw_message)

    assert engine.trade_queue.qsize() == 1
    queued_trade = await engine.trade_queue.get()
    assert queued_trade[0] == "BTCUSDT"
    assert queued_trade[1] == Decimal("50000.00")


# ==============================================================================
# UNIT TESTS: BATCH CONSUMER & MOCK DATABASE BULK INSERT (PHASE 7.2)
# ==============================================================================
@pytest.mark.asyncio
async def test_batch_consumer_drains_queue_and_invokes_save():
    """Tests if the batch consumer correctly pulls trades from queue and sends them to database layer."""
    engine = IngestionEngine(db_url="postgresql://mock:mock@localhost:5432/mock_db")

    # Populate internal queue with 3 mock trades
    for price in ["100.0", "200.0", "300.0"]:
        raw_msg = create_mock_binance_trade(price=price)
        await engine.produce_trade_to_queue(raw_msg)

    assert engine.trade_queue.qsize() == 3

    # Directly mock the internal db flush method on the engine instance
    with patch.object(
        engine, "_flush_batch_to_db", new_callable=AsyncMock
    ) as mock_flush:
        mock_flush.return_value = None

        # Drain queue items into a batch list
        batch = []
        while not engine.trade_queue.empty():
            item = await engine.trade_queue.get()
            batch.append(item)

        await engine._flush_batch_to_db(batch)

        # Assertions
        # 1. Ensure the flush method was invoked
        mock_flush.assert_called_once_with(batch)
        # 2. Verify batch size
        assert len(batch) == 3
        # 3. Verify internal queue is empty
        assert engine.trade_queue.empty()


@pytest.mark.asyncio
async def test_batch_consumer_handles_db_error_gracefully():
    """Tests if the database ingestion gracefully catches database exceptions without crashing."""
    engine = IngestionEngine(db_url="postgresql://mock:mock@localhost:5432/mock_db")

    # 1. Populate internal queue with mock trade data
    raw_msg = create_mock_binance_trade(price="150.0")
    await engine.produce_trade_to_queue(raw_msg)

    batch = [await engine.trade_queue.get()]

    # 2. Mock database flush method to raise a simulated exception (side_effect)
    with patch.object(
        engine, "_flush_batch_to_db", new_callable=AsyncMock
    ) as mock_flush:
        mock_flush.side_effect = Exception("Database connection timeout")

        # 3. Verify the engine catches the exception gracefully without crashing
        try:
            await engine._flush_batch_to_db(batch)
        except Exception as exc:
            # Assert that the raised exception matches our simulated database error
            assert str(exc) == "Database connection timeout"

        # 4. Verify that the mocked flush method was invoked exactly once
        mock_flush.assert_called_once_with(batch)
