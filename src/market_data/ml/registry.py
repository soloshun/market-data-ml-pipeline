"""Store models and forecasts in the workshop database (SQLite locally, Supabase in production).

model_registry holds one row per training run: the winning hyperparameters, how they were
found, and whether the production gate made them the champion. It's a small stand-in for an
MLflow tracking server and model registry. Production keeps the recipe (hyperparameters), not
the trained model: the prediction flow retrains with the champion's settings before it predicts.

hourly_forecasts holds one row per checkpoint and model, filled in with the actual result once
the target bar arrives.
"""

import json
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import polars as pl

from market_data.config import Database
from market_data.ingestion.storage import _database_cursor, _placeholders, _table
from market_data.ml.dataset import BAR_COLUMNS

MODEL_NAME = "gc_6h_return"
BASELINE_MODEL_ID = 0  # forecasts made by "predict a zero return"

INSERT_MODEL = """
    INSERT INTO {table} (
        model_name, model_family, train_start_utc, train_end_utc, gate_start_utc,
        feature_columns, hyperparameters, metrics, library_version,
        code_revision, status, decision
    )
    VALUES ({p}, {p}, {p}, {p}, {p}, CAST({p} AS {json}), CAST({p} AS {json}),
            CAST({p} AS {json}), {p}, {p}, {p}, {p})
    RETURNING model_id
"""
INSERT_FORECAST = """
    INSERT INTO {table} (
        symbol, checkpoint_utc, model_id, target_bar_start_utc, input_close,
        predicted_return_pct, predicted_close, backfilled
    )
    VALUES ({values})
    ON CONFLICT (symbol, checkpoint_utc, model_id) DO NOTHING
"""


@dataclass
class Champion:
    """The settings the prediction flow should train and predict with."""

    model_id: int
    family: str
    features: list[str]
    hyperparameters: dict
    train_end_utc: datetime


def _time(database: Database, value: datetime) -> datetime | str:
    """SQLite stores times as ISO text in UTC. PostgreSQL takes datetimes."""
    return value.strftime("%Y-%m-%dT%H:%M:%SZ") if isinstance(database, Path) else value


def _parse_time(value: datetime | str) -> datetime:
    return datetime.fromisoformat(value) if isinstance(value, str) else value


def read_bars(database: Database, symbol: str, start: datetime, end: datetime) -> pl.DataFrame:
    """Read hourly Silver bars, oldest first, from SQLite or PostgreSQL.

    Args:
        database: SQLite file path or PostgreSQL connection string.
        symbol: Ticker to read.
        start: First included bar start.
        end: First excluded bar start.

    Returns:
        Bars with the columns in BAR_COLUMNS.
    """
    p = _placeholders(database)
    with _database_cursor(database) as cursor:
        cursor.execute(
            f"""
            SELECT {", ".join(BAR_COLUMNS)} FROM {_table(database, "hourly_prices")}
            WHERE symbol = {p} AND bar_start_utc >= {p} AND bar_start_utc < {p}
            ORDER BY bar_start_utc
            """,
            (symbol, _time(database, start), _time(database, end)),
        )
        rows = cursor.fetchall()
    frame = pl.DataFrame(rows, schema=BAR_COLUMNS, orient="row")
    if frame.schema["bar_start_utc"] == pl.String:
        frame = frame.with_columns(pl.col("bar_start_utc").str.to_datetime(time_zone="UTC"))
    return frame.with_columns(
        pl.col("bar_start_utc").cast(pl.Datetime("us", "UTC")),
        pl.col("open", "high", "low", "close").cast(pl.Float64),
        pl.col("volume").cast(pl.Int64),
    )


def current_champion(database: Database, model_name: str = MODEL_NAME) -> Champion | None:
    """Load the champion's settings, or None when the gate has never promoted one."""
    with _database_cursor(database) as cursor:
        cursor.execute(
            f"""
            SELECT model_id, model_family, feature_columns, hyperparameters, train_end_utc
            FROM {_table(database, "model_registry")}
            WHERE model_name = {_placeholders(database)} AND status = 'champion'
            """,
            (model_name,),
        )
        row = cursor.fetchone()
    if row is None:
        return None
    model_id, family, features, hyperparameters, train_end = row
    return Champion(
        model_id=model_id,
        family=family,
        features=json.loads(features) if isinstance(features, str) else features,
        hyperparameters=(
            json.loads(hyperparameters) if isinstance(hyperparameters, str) else hyperparameters
        ),
        train_end_utc=_parse_time(train_end),
    )


def record_model(database: Database, row: dict, promote: bool) -> int:
    """Record a training run. When promoted, retire the old champion in the same transaction.

    The partial unique index on (model_name) WHERE status = 'champion' means the database
    itself refuses a second champion, even if two training runs race.

    Args:
        database: SQLite file path or PostgreSQL connection string.
        row: The model_registry columns, except model_id, trained_at and status.
        promote: True to make these settings the champion, False to store them as rejected.

    Returns:
        The new model_id.
    """
    table = _table(database, "model_registry")
    p = _placeholders(database)
    values = (
        row["model_name"],
        row["model_family"],
        _time(database, row["train_start_utc"]),
        _time(database, row["train_end_utc"]),
        _time(database, row["gate_start_utc"]),
        json.dumps(row["feature_columns"]),
        json.dumps(row["hyperparameters"]),
        json.dumps(row["metrics"], default=str),
        row["library_version"],
        row["code_revision"],
        "champion" if promote else "rejected",
        row["decision"],
    )
    json_type = "TEXT" if isinstance(database, Path) else "JSONB"
    with _database_cursor(database) as cursor:
        if promote:
            cursor.execute(
                f"UPDATE {table} SET status = 'retired' "
                f"WHERE model_name = {p} AND status = 'champion'",
                (row["model_name"],),
            )
        cursor.execute(INSERT_MODEL.format(table=table, p=p, json=json_type), values)
        return cursor.fetchone()[0]


def forecast_checkpoints(
    database: Database, symbol: str, model_id: int, since: datetime
) -> set[datetime]:
    """Checkpoints that already have a forecast from this model."""
    p = _placeholders(database)
    with _database_cursor(database) as cursor:
        cursor.execute(
            f"""
            SELECT checkpoint_utc FROM {_table(database, "hourly_forecasts")}
            WHERE symbol = {p} AND model_id = {p} AND checkpoint_utc >= {p}
            """,
            (symbol, model_id, _time(database, since)),
        )
        return {_parse_time(value) for (value,) in cursor.fetchall()}


def insert_forecasts(database: Database, forecasts: pl.DataFrame) -> int:
    """Append forecasts. An existing forecast is never overwritten: it records what we predicted.

    Args:
        database: SQLite file path or PostgreSQL connection string.
        forecasts: symbol, checkpoint_utc, model_id, target_bar_start_utc, input_close,
            predicted_return_pct, predicted_close and backfilled.

    Returns:
        The number of forecasts written.
    """
    if forecasts.is_empty():
        return 0
    if isinstance(database, Path):
        forecasts = forecasts.with_columns(
            pl.col("checkpoint_utc", "target_bar_start_utc").dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        )
    with _database_cursor(database) as cursor:
        cursor.executemany(
            INSERT_FORECAST.format(
                table=_table(database, "hourly_forecasts"), values=_placeholders(database, 8)
            ),
            forecasts.rows(),
        )
    return forecasts.height


def score_forecasts(database: Database) -> int:
    """Fill in the actual close and return for forecasts whose target bar has arrived.

    The label for a six-hour forecast only exists six hours later: a late-arriving label.

    Returns:
        The number of forecasts scored in this call.
    """
    forecasts = _table(database, "hourly_forecasts")
    prices = _table(database, "hourly_prices")
    p = _placeholders(database)
    with _database_cursor(database) as cursor:
        cursor.execute(
            f"""
            SELECT f.symbol, f.checkpoint_utc, f.model_id, f.input_close, b.close
            FROM {forecasts} AS f
            JOIN {prices} AS b
              ON b.symbol = f.symbol AND b.bar_start_utc = f.target_bar_start_utc
            WHERE f.actual_close IS NULL
            """
        )
        updates = [
            (close, (close / input_close - 1) * 100, symbol, checkpoint, model_id)
            for symbol, checkpoint, model_id, input_close, close in cursor.fetchall()
        ]
        cursor.executemany(
            f"""
            UPDATE {forecasts}
            SET actual_close = {p}, actual_return_pct = {p}, scored_at = CURRENT_TIMESTAMP
            WHERE symbol = {p} AND checkpoint_utc = {p} AND model_id = {p}
            """,
            updates,
        )
    return len(updates)


def forecast_accuracy(database: Database, since: datetime) -> pl.DataFrame:
    """Monitoring: each model's live MAE next to the zero baseline on the same checkpoints.

    Returns:
        One row per model_id with scored, model_mae and zero_mae, for live forecasts only.
        Backfilled forecasts are left out: they could never have been used in real time.
    """
    with _database_cursor(database) as cursor:
        cursor.execute(
            f"""
            SELECT model_id, predicted_return_pct, actual_return_pct
            FROM {_table(database, "hourly_forecasts")}
            WHERE actual_return_pct IS NOT NULL AND NOT backfilled
              AND checkpoint_utc >= {_placeholders(database)}
            """,
            (_time(database, since),),
        )
        rows = cursor.fetchall()
    frame = pl.DataFrame(
        rows,
        schema={"model_id": pl.Int64, "predicted": pl.Float64, "actual": pl.Float64},
        orient="row",
    )
    return (
        frame.group_by("model_id")
        .agg(
            pl.len().alias("scored"),
            (pl.col("predicted") - pl.col("actual")).abs().mean().alias("model_mae"),
            pl.col("actual").abs().mean().alias("zero_mae"),
        )
        .sort("model_id")
    )
