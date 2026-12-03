"""Acquire hourly bars, freeze them as a snapshot, and build one training example per checkpoint.

The prediction question: at each weekday checkpoint (00:00, 06:00, 12:00 and 18:00 UTC),
what will the percentage return be over the next six hours? At a checkpoint only completed
bars are known, so the input is the bar that started one hour earlier, and the target is the
close of the bar that ends six hours after the checkpoint.
"""

import json
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path

import numpy as np
import polars as pl

from market_data.ingestion.validation import HOURLY_KEY, validate_hourly_prices

CHECKPOINT_HOURS = (0, 6, 12, 18)
HORIZON = timedelta(hours=6)
BAR = timedelta(hours=1)
BAR_COLUMNS = [*HOURLY_KEY, "open", "high", "low", "close", "volume"]


def fetch_live_bars(symbol: str, start: datetime, end: datetime) -> pl.DataFrame:
    """Download hourly bars from Yahoo Finance and validate them with the Silver rules.

    This is the same fetch and validation code the hourly Prefect flow runs, so the
    result has the shape of the Silver table without needing database credentials.

    Args:
        symbol: Yahoo Finance ticker, for example GC=F.
        start: First included bar start, with a timezone.
        end: First excluded bar start, with a timezone. Yahoo keeps about 730 days of hourly bars.

    Returns:
        Validated bars with the columns in BAR_COLUMNS.
    """
    from market_data.ingestion.sources import fetch_yahoo_hourly

    raw = fetch_yahoo_hourly(symbol, start, end)
    return validate_hourly_prices(raw, symbol, start, end).select(BAR_COLUMNS)


def synthetic_bars(
    start: datetime, end: datetime, symbol: str = "XAUUSD-DEMO", seed: int = 7
) -> pl.DataFrame:
    """Generate realistic-looking hourly bars for practice without a network or database.

    The series has fat-tailed returns, busier London and New York hours, a daily one-hour
    pause at 21:00 UTC, and a weekend closure from Friday 21:00 to Sunday 22:00 UTC. It runs
    through the same Silver validation as live data.

    Args:
        start: First bar start, in UTC.
        end: First excluded bar start, in UTC.
        symbol: Ticker to attach to the rows.
        seed: Random seed, so everyone gets the same series.

    Returns:
        Validated bars with the columns in BAR_COLUMNS.
    """
    rng = np.random.default_rng(seed)
    hours = pl.datetime_range(start, end - BAR, BAR, time_zone="UTC", eager=True)
    weekday, hour = hours.dt.weekday().to_numpy(), hours.dt.hour().to_numpy()
    closed = (
        (hour == 21)
        | (weekday == 6)
        | ((weekday == 5) & (hour > 21))
        | ((weekday == 7) & (hour < 22))
    )
    hours = hours.filter(pl.Series(~closed))
    hour = hours.dt.hour().to_numpy()
    busy = np.where((hour >= 7) & (hour <= 16), 1.8, 1.0)  # London and New York sessions
    volatility = 0.18 * busy * np.exp(0.3 * np.sin(np.arange(hours.len()) / 400))
    noise = volatility * rng.standard_t(df=4, size=hours.len()) / np.sqrt(2) + 0.002
    # A planted pattern a model can learn: after a strong six-hour move, prices drift back.
    # Real gold has little of this, which is why the notebook also runs on live data.
    returns = noise.copy()
    for i in range(6, len(returns)):
        returns[i] -= 0.1 * returns[i - 6 : i].sum()
    close = 2600 * np.exp(np.cumsum(returns) / 100)
    open_ = np.concatenate([[close[0]], close[:-1]])
    wick = np.abs(rng.normal(0, 0.6, size=(2, hours.len()))) * volatility * close / 100
    raw = pl.DataFrame(
        {
            "Date": hours,
            "Open": open_,
            "High": np.maximum(open_, close) + wick[0],
            "Low": np.minimum(open_, close) - wick[1],
            "Close": close,
            "Volume": (rng.gamma(2.0, 2500, hours.len()) * busy).round().astype(np.int64),
        }
    )
    return validate_hourly_prices(raw, symbol, start, end).select(BAR_COLUMNS)


def save_snapshot(bars: pl.DataFrame, directory: Path, source: str, details: dict) -> Path:
    """Freeze the bars used for training, with a metadata file that records where they came from.

    Live tables change: Yahoo revises bars, and new bars arrive every hour. A frozen snapshot
    makes the notebook's results repeatable and lets a later model say exactly what it saw.

    Args:
        bars: Bars with the columns in BAR_COLUMNS.
        directory: Folder for the snapshot. data/ml/ is ignored by Git.
        source: Where the bars came from: yfinance, supabase or synthetic.
        details: Anything else needed to recreate it, such as the query or the request window.

    Returns:
        Path of the Parquet file. The metadata sits beside it with a .json suffix.
    """
    created = datetime.now(UTC)
    first, last = bars["bar_start_utc"].min(), bars["bar_start_utc"].max()
    path = directory / f"hourly_{source}_{created:%Y%m%dT%H%M%SZ}.parquet"
    directory.mkdir(parents=True, exist_ok=True)
    bars.write_parquet(path)
    metadata = {
        "source": source,
        "symbols": sorted(bars["symbol"].unique().to_list()),
        "rows": bars.height,
        "first_bar_start_utc": first.isoformat(),
        "last_bar_start_utc": last.isoformat(),
        "created_at_utc": created.isoformat(),
        "git_commit": git_commit(),
        **details,
    }
    path.with_suffix(".json").write_text(json.dumps(metadata, indent=2, default=str) + "\n")
    return path


def load_snapshot(path: Path) -> tuple[pl.DataFrame, dict]:
    """Read a snapshot and its metadata.

    Args:
        path: Parquet file written by save_snapshot.

    Returns:
        The bars and the metadata dictionary.
    """
    return pl.read_parquet(path), json.loads(path.with_suffix(".json").read_text())


def checkpoint_inputs(features: pl.DataFrame, feature_columns: list[str]) -> pl.DataFrame:
    """Find every weekday checkpoint and the features known at that moment.

    At a checkpoint only completed bars are known, so the input is the bar that started one
    hour earlier. The prediction flow uses this directly. Training adds the target.

    Args:
        features: One row per bar with close and the feature columns, from add_model_features.
        feature_columns: Columns to use as model inputs.

    Returns:
        One row per checkpoint with symbol, checkpoint_utc, input_bar_start_utc,
        target_bar_start_utc, close and the features. Rows with missing features are skipped.
    """
    return (
        features.with_columns((pl.col("bar_start_utc") + BAR).alias("checkpoint_utc"))
        .filter(
            pl.col("checkpoint_utc").dt.hour().is_in(CHECKPOINT_HOURS),
            pl.col("checkpoint_utc").dt.weekday() <= 5,
        )
        .drop_nulls(feature_columns)
        .select(
            "symbol",
            "checkpoint_utc",
            pl.col("bar_start_utc").alias("input_bar_start_utc"),
            (pl.col("checkpoint_utc") + HORIZON - BAR).alias("target_bar_start_utc"),
            "close",
            *feature_columns,
        )
        .sort("symbol", "checkpoint_utc")
    )


def build_examples(features: pl.DataFrame, feature_columns: list[str]) -> pl.DataFrame:
    """Build one training example per checkpoint: the features then, and the return six hours later.

    Args:
        features: One row per bar with close and the feature columns, from add_model_features.
        feature_columns: Columns to use as model inputs.

    Returns:
        The checkpoint_inputs columns plus target_close and target_return_pct (percent).
        Checkpoints whose target bar is missing (a closure or a feed gap) are skipped.
    """
    targets = features.select(
        "symbol",
        pl.col("bar_start_utc").alias("target_bar_start_utc"),
        pl.col("close").alias("target_close"),
    )
    return (
        checkpoint_inputs(features, feature_columns)
        .join(targets, on=["symbol", "target_bar_start_utc"], how="inner")
        .with_columns(
            ((pl.col("target_close") / pl.col("close") - 1) * 100).alias("target_return_pct")
        )
        .sort("symbol", "checkpoint_utc")
    )


def git_commit() -> str | None:
    """Return the current commit, or None outside a Git checkout."""
    try:
        result = subprocess.run(
            ["git", "rev-parse", "HEAD"], capture_output=True, text=True, check=True, timeout=5
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return result.stdout.strip()
