import math
from collections import deque
from datetime import datetime
from config.settings import settings  # <--- 1. EKSİK: Import eklendi


class RealTimeMetricsCalculator:
    """Calculates real-time financial metrics (VWAP, Volatility) using a sliding time window."""

    def __init__(self, window_seconds: int = 60):
        # Time window duration in seconds (e.g., 60 seconds)
        self.window_seconds = window_seconds

        # Double-ended queue storing trade tuples: (timestamp, price, volume)
        self.window = deque()

    def add_trade(self, price: float, volume: float, timestamp: datetime) -> None:
        """Appends a new trade to the queue and purges expired trades outside the time window."""
        self.window.append((timestamp, price, volume))

        # Evict trades older than window_seconds
        current_time = timestamp
        while self.window:
            oldest_time = self.window[0][0]
            if (current_time - oldest_time).total_seconds() > self.window_seconds:
                self.window.popleft()  # Drop expired trade from the left
            else:
                break

    def calculate_vwap(self) -> float:
        """Calculates Volume-Weighted Average Price (VWAP) for trades within the current window."""
        if not self.window:
            return 0.0

        total_price_volume = sum(price * volume for _, price, volume in self.window)
        total_volume = sum(volume for _, price, volume in self.window)

        if total_volume == 0:
            return 0.0

        return total_price_volume / total_volume

    def calculate_volatility(self) -> float:
        """Calculates price volatility (standard deviation) for trades within the current window."""
        if len(self.window) < 2:
            return 0.0  # At least 2 trades are required to calculate standard deviation

        prices = [price for _, price, _ in self.window]
        mean_price = sum(prices) / len(prices)

        # Population variance formula: average of squared deviations from the mean
        variance = sum((p - mean_price) ** 2 for p in prices) / len(prices)
        return math.sqrt(variance)

    # <--- 2. EKSİK: check_alerts sınıfın İÇİNE alındı (sağa kaydırıldı)
    def check_alerts(self, current_price: float, symbol: str) -> list[dict]:
        """Checks calculated metrics against system thresholds and returns triggered alerts."""
        alerts = []
        if len(self.window) < 2:
            return alerts

        current_time = self.window[-1][0]
        vwap = self.calculate_vwap()
        volatility = self.calculate_volatility()

        # 1. High Volatility Check
        if volatility > settings.VOLATILITY_THRESHOLD:
            alerts.append(
                {
                    "symbol": symbol,
                    "alert_type": "HIGH_VOLATILITY",
                    "message": f"High price volatility detected: {volatility:.4f} (Threshold: {settings.VOLATILITY_THRESHOLD})",
                    "metric_value": round(volatility, 4),
                    "timestamp": current_time,
                }
            )

        # 2. VWAP Price Deviation Check
        if vwap > 0:
            deviation = abs(current_price - vwap) / vwap
            if deviation > settings.VWAP_DEVIATION_THRESHOLD:
                alerts.append(
                    {
                        "symbol": symbol,
                        "alert_type": "VWAP_DEVIATION",
                        "message": f"Price deviated from VWAP by {deviation:.2%}. Price: {current_price}, VWAP: {vwap:.2f}",
                        "metric_value": round(deviation, 4),
                        "timestamp": current_time,
                    }
                )

        return alerts
