from dataclasses import dataclass
from datetime import datetime


@dataclass
class SystemAlert:
    """Represents a financial alert triggered by market data metrics."""

    symbol: str
    alert_type: str
    message: str
    triggered_at: datetime
