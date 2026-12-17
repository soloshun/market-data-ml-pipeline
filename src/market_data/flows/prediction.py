"""Batch serving: forecast every recent checkpoint, then score forecasts whose target has arrived.

Runs a few minutes after each hourly ingestion. It reads the champion's hyperparameters from
market_data.model_registry, trains a model with them on the stored history, and predicts.
Missed checkpoints are filled in automatically, the way ingestion catches up with a watermark.
"""

from datetime import UTC, datetime, timedelta

import numpy as np
import polars as pl
from prefect import flow, get_run_logger, task
from prefect.cache_policies import NO_CACHE

from market_data import config
from market_data.flows._shared import database_target
from market_data.ml import registry
from market_data.ml.dataset import build_examples, checkpoint_inputs
from market_data.ml.features import FEATURES, add_model_features
from market_data.ml.train import make_model

WARM_UP = timedelta(days=5)  # enough earlier bars for every 20-bar feature window


@task(cache_policy=NO_CACHE)
def make_forecasts(
    database, symbol: str, lookback_days: int, history_days: int, now: datetime
) -> pl.DataFrame:
    """Forecast each checkpoint in the lookback window that has no forecast from this model yet."""
    logger = get_run_logger()
    champion = registry.current_champion(database)
    if champion is None:
        model_id, columns = registry.BASELINE_MODEL_ID, FEATURES
        logger.warning("No champion model yet. Forecasting with the zero-return baseline.")
    else:
        model_id, columns = champion.model_id, champion.features
        logger.info("Champion: model %d (%s).", model_id, champion.family)

    since = now - timedelta(days=lookback_days)
    start = since - WARM_UP if champion is None else now - timedelta(days=history_days)
    features = add_model_features(registry.read_bars(database, symbol, start, now))
    done = registry.forecast_checkpoints(database, symbol, model_id, since)
    inputs = checkpoint_inputs(features, columns).filter(
        pl.col("checkpoint_utc").is_between(since, now),
        ~pl.col("checkpoint_utc").is_in(list(done)),
    )
    if inputs.is_empty():
        logger.info("Every checkpoint since %s already has a forecast.", since)
        return inputs
    if champion is None:
        predicted = np.zeros(inputs.height)
    else:
        # Retrain with the champion's settings on every example whose target is already known,
        # all of them earlier than the checkpoints being forecast.
        examples = build_examples(features, columns).filter(
            pl.col("target_bar_start_utc") < inputs["checkpoint_utc"].min()
        )
        model = make_model(champion.family, champion.hyperparameters).fit(
            examples.select(columns).to_numpy(), examples["target_return_pct"].to_numpy()
        )
        logger.info("Trained with the champion's settings on %d examples.", examples.height)
        predicted = model.predict(inputs.select(columns).to_numpy())
    return inputs.select(
        "symbol",
        "checkpoint_utc",
        pl.lit(model_id, dtype=pl.Int64).alias("model_id"),
        "target_bar_start_utc",
        pl.col("close").alias("input_close"),
        pl.Series("predicted_return_pct", predicted, dtype=pl.Float64),
        (pl.col("close") * (1 + pl.Series(predicted) / 100)).alias("predicted_close"),
        # A forecast made long after its checkpoint could never have been used live.
        (pl.lit(now) - pl.col("checkpoint_utc") > timedelta(hours=1)).alias("backfilled"),
    )


@flow(name="return-forecast", persist_result=False)
def forecast_returns(
    lookback_days: int = 7,
    history_days: int = 730,
    symbol: str = config.LIVE_SYMBOL,
    require_db: bool = False,
    database_secret_block: str | None = None,
) -> pl.DataFrame:
    """Store six-hour return forecasts for recent checkpoints and score older ones.

    Args:
        lookback_days: Fill in missing forecasts this far back (automatic backfill).
        history_days: How much stored history to train on with the champion's settings.
        symbol: Ticker whose stored hourly bars to use.
        require_db: Require PostgreSQL from DATABASE_URL when there is no Secret block.
        database_secret_block: Name of the Prefect Secret with the PostgreSQL URI.

    Returns:
        The forecasts written in this run.
    """
    logger = get_run_logger()
    database = database_target(require_db, database_secret_block)
    now = datetime.now(UTC)
    forecasts = make_forecasts(database, symbol, lookback_days, history_days, now)
    written = registry.insert_forecasts(database, forecasts)
    for row in forecasts.tail(3).iter_rows(named=True):
        logger.info(
            "%s checkpoint %s: %+.3f %% → %.2f by the close of the bar starting %s.",
            row["symbol"],
            row["checkpoint_utc"],
            row["predicted_return_pct"],
            row["predicted_close"],
            row["target_bar_start_utc"],
        )
    scored = registry.score_forecasts(database)
    logger.info("Wrote %d forecasts and scored %d earlier ones.", written, scored)
    for row in registry.forecast_accuracy(database, now - timedelta(days=30)).iter_rows(named=True):
        logger.info(
            "Last 30 days, model %d: live MAE %.4f vs zero baseline %.4f over %d checkpoints.",
            row["model_id"],
            row["model_mae"],
            row["zero_mae"],
            row["scored"],
        )
    return forecasts
