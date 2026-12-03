"""Trailing model features, shared by training and prediction.

Training and prediction must compute features with the same code. If they don't, the model
sees one thing in training and another in production: training/serving skew. Every feature
here uses only the current and earlier bars, and every one is a return or a ratio, not a raw
price, so it means the same thing whether gold trades at 2,000 or 4,000.
"""

import math

import polars as pl

from market_data.ingestion.features import build_hourly_features
from market_data.ingestion.validation import HOURLY_KEY

# The Gold table already stores these (see ingestion/features.py).
GOLD_FEATURES = ["hourly_return", "volatility_5"]
# Computed here for now. They move into the Gold table in a later, deliberate schema change.
EXTRA_FEATURES = [
    "return_lag_2",
    "return_lag_3",
    "return_lag_6",
    "momentum_6",
    "distance_from_sma_20",
    "volatility_20",
    "bar_range",
    "relative_volume",
]
TIME_FEATURES = ["hour_sin", "hour_cos", "weekday_sin", "weekday_cos"]
FEATURES = [*GOLD_FEATURES, *EXTRA_FEATURES, *TIME_FEATURES]


def add_model_features(bars: pl.DataFrame) -> pl.DataFrame:
    """Add every model feature to hourly Silver bars.

    Args:
        bars: Silver bars with symbol, bar_start_utc, open, high, low, close and volume.

    Returns:
        The bars with the Gold features and the columns in FEATURES. Early rows hold
        nulls until each window has enough history (up to 20 bars).
    """
    gold = build_hourly_features(bars)
    ret = pl.col("hourly_return")
    close = pl.col("close")
    # Time features describe the checkpoint this bar feeds: one hour after the bar starts.
    checkpoint = pl.col("bar_start_utc") + pl.duration(hours=1)
    hour = checkpoint.dt.hour()
    weekday = checkpoint.dt.weekday() - 1  # Monday = 0
    average_volume = pl.col("volume").cast(pl.Float64).rolling_mean(window_size=20).over("symbol")
    return (
        bars.sort(HOURLY_KEY)
        .join(gold, on=HOURLY_KEY, how="left")
        .with_columns(
            ret.shift(1).over("symbol").alias("return_lag_2"),
            ret.shift(2).over("symbol").alias("return_lag_3"),
            ret.shift(5).over("symbol").alias("return_lag_6"),
            ((close / close.shift(6) - 1) * 100).over("symbol").alias("momentum_6"),
            ((close / pl.col("sma_20") - 1) * 100).alias("distance_from_sma_20"),
            ret.rolling_std(window_size=20, ddof=1).over("symbol").alias("volatility_20"),
            ((pl.col("high") - pl.col("low")) / close * 100).alias("bar_range"),
            # Some feeds report zero volume for a while. Treat that as ordinary activity.
            pl.when(average_volume > 0)
            .then(pl.col("volume") / average_volume)
            .when(average_volume.is_not_null())
            .then(1.0)
            .alias("relative_volume"),
            (2 * math.pi * hour / 24).sin().alias("hour_sin"),
            (2 * math.pi * hour / 24).cos().alias("hour_cos"),
            (2 * math.pi * weekday / 7).sin().alias("weekday_sin"),
            (2 * math.pi * weekday / 7).cos().alias("weekday_cos"),
        )
    )
