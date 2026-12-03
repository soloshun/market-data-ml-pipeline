"""Time-ordered splits and the scores every model is compared on."""

from datetime import datetime

import numpy as np
import polars as pl

from market_data.ml.dataset import HORIZON


def split_at(examples: pl.DataFrame, test_start: datetime) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Split examples at a moment in time, dropping training targets that reach past it.

    A training example is dropped when its target arrives after the test period starts, so no
    target overlaps the test period (a gap, sometimes called purging).

    Args:
        examples: Output of build_examples.
        test_start: First checkpoint of the test period.

    Returns:
        The training examples and the test examples.
    """
    test = examples.filter(pl.col("checkpoint_utc") >= test_start)
    train = examples.filter(pl.col("checkpoint_utc") + HORIZON <= test_start)
    return train, test


def chronological_split(
    examples: pl.DataFrame, test_fraction: float = 0.2
) -> tuple[pl.DataFrame, pl.DataFrame, datetime]:
    """Split examples by time: older ones train, the newest ones test.

    Never split time series randomly. A random split lets the model train on Thursday and
    be tested on Wednesday, which it could never do in production.

    Args:
        examples: Output of build_examples.
        test_fraction: Share of checkpoints kept for the final test.

    Returns:
        The training examples, the test examples, and the first test checkpoint.

    Raises:
        ValueError: The fraction leaves either side empty.
    """
    if not 0 < test_fraction < 1:
        raise ValueError("test_fraction must be between 0 and 1.")
    checkpoints = examples["checkpoint_utc"].unique().sort()
    test_start = checkpoints[int(len(checkpoints) * (1 - test_fraction))]
    train, test = split_at(examples, test_start)
    if train.is_empty() or test.is_empty():
        raise ValueError("Not enough examples for this split.")
    return train, test, test_start


def score(actual: np.ndarray, predicted: np.ndarray) -> dict[str, float]:
    """Score six-hour return forecasts, in percentage points.

    Args:
        actual: Observed returns.
        predicted: Forecast returns for the same checkpoints.

    Returns:
        mae: mean absolute error, the main metric. Lower is better.
        rmse: root mean squared error. It punishes large misses more than MAE.
        hit_rate: share of checkpoints where the forecast had the right sign (up or down).
            NaN when the model never predicts a direction, like the zero-return baseline.
    """
    actual, predicted = np.asarray(actual, dtype=float), np.asarray(predicted, dtype=float)
    error = predicted - actual
    moved = (predicted != 0) & (actual != 0)
    hits = np.sign(predicted[moved]) == np.sign(actual[moved])
    return {
        "mae": float(np.mean(np.abs(error))),
        "rmse": float(np.sqrt(np.mean(error**2))),
        "hit_rate": float(hits.mean()) if moved.any() else float("nan"),
    }
