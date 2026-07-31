import os
from pathlib import Path
from dotenv import load_dotenv

# Locate the project root directory and load the environment variables from .env
BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(dotenv_path=BASE_DIR / ".env")


class Settings:
    """Central configuration management system for the application."""

    ENV: str = os.getenv("ENV", "development")

    # PostgreSQL Configuration
    DB_USER: str = os.getenv("DB_USER", "postgres_user")
    DB_PASSWORD: str = os.getenv("DB_PASSWORD", "super_secret_password_123")
    DB_NAME: str = os.getenv("DB_NAME", "market_data_db")
    DB_HOST: str = os.getenv("DB_HOST", "localhost")
    DB_PORT: int = int(os.getenv("DB_PORT", 5432))

    # Async Connection Pool Configuration
    DB_MIN_SIZE: int = int(os.getenv("DB_MIN_SIZE", 5))
    DB_MAX_SIZE: int = int(os.getenv("DB_MAX_SIZE", 20))

    @property
    def DATABASE_URL(self) -> str:
        """Construct and return the PostgreSQL DSN URL required by asyncpg."""
        return f"postgresql://{self.DB_USER}:{self.DB_PASSWORD}@{self.DB_HOST}:{self.DB_PORT}/{self.DB_NAME}"


# Instantiate the settings object for easy import across the project
settings = Settings()

BINANCE_TRADE_SCHEMA = {
    "type": "object",
    "properties": {
        "e": {"type": "string"},  # Event type
        "E": {"type": "integer"},  # Event time
        "s": {"type": "string"},  # Symbol
        "t": {"type": "integer"},  # Trade ID
        "p": {"type": "string"},  # Price
        "q": {"type": "string"},  # Quantity
        "b": {"type": "integer"},  # Buyer order ID
        "a": {"type": "integer"},  # Seller order ID
        "T": {"type": "integer"},  # Trade time
        "m": {"type": "boolean"},  # Is buyer market maker?
        "M": {"type": "boolean"},  # Ignore
    },
    "required": ["s", "p", "q", "T"],
}


# 💡 STAGE 5.2: Alert System Thresholds
VOLATILITY_THRESHOLD: float = float(os.getenv("VOLATILITY_THRESHOLD", 50.0))
VWAP_DEVIATION_THRESHOLD: float = float(os.getenv("VWAP_DEVIATION_THRESHOLD", 0.02))
