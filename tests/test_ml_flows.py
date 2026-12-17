"""Training promotes through the gate, prediction serves the champion and scores itself."""

import sqlite3
from contextlib import closing
from datetime import UTC, datetime, timedelta

import polars as pl
import pytest
from prefect.testing.utilities import prefect_test_harness

from market_data.ingestion import storage
from market_data.ml import registry
from market_data.ml.dataset import synthetic_bars

pytest.importorskip("market_data.ml.train")
from market_data.flows.prediction import forecast_returns  # noqa: E402
from market_data.flows.training import gate_decision, train_return_model  # noqa: E402

SYMBOL = "XAUUSD-DEMO"


@pytest.fixture(scope="module", autouse=True)
def prefect():
    with prefect_test_harness():
        yield


@pytest.fixture
def database(tmp_path, monkeypatch):
    """A SQLite database holding 400 days of synthetic bars up to the current hour."""
    path = tmp_path / "ml.sqlite3"
    monkeypatch.setenv("SQLITE_DB_PATH", str(path))
    end = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    bars = synthetic_bars(end - timedelta(days=400), end)
    storage.load_hourly_prices(
        path, bars.with_columns(pl.lit(None).alias("_rescued_data")), "fixture"
    )
    return path


def rows(path, query):
    with closing(sqlite3.connect(path)) as connection:
        return connection.execute(query).fetchall()


@pytest.mark.parametrize(
    ("args", "promoted", "reason"),
    [
        ((30, 0.50, 0.50, None), True, "no champion yet"),
        ((30, 0.505, 0.50, None), True, "passed both gates"),  # within the 2 % tolerance
        ((30, 0.52, 0.50, None), False, "gate 1"),
        ((30, 0.49, 0.50, 0.40), False, "gate 2"),
        ((10, 0.40, 0.50, None), False, "only 10 gate checkpoints"),
    ],
)
def test_gate_decision(args, promoted, reason):
    promote, decision = gate_decision(*args, 15, 0.02, 0.01)
    assert promote is promoted
    assert reason in decision


def test_training_records_one_champion_and_prediction_serves_it(database):
    first = train_return_model(n_trials=2, history_days=400, symbol=SYMBOL)
    assert first["status"] == "champion"
    champion = registry.current_champion(database)
    assert champion.model_id == first["model_id"]
    assert champion.hyperparameters

    forecasts = forecast_returns(lookback_days=7, symbol=SYMBOL)
    assert forecasts.height > 0
    assert set(forecasts["model_id"]) == {first["model_id"]}
    assert forecast_returns(lookback_days=7, symbol=SYMBOL).is_empty()  # nothing new to forecast
    scored = rows(database, "SELECT count(*) FROM hourly_forecasts WHERE actual_close IS NOT NULL")
    assert scored[0][0] > 0

    second = train_return_model(n_trials=2, history_days=400, symbol=SYMBOL)
    statuses = rows(database, "SELECT status FROM model_registry ORDER BY model_id")
    assert len(statuses) == 2
    assert [s for (s,) in statuses].count("champion") == 1
    if second["status"] == "champion":
        assert statuses[0][0] == "retired"


def test_prediction_falls_back_to_the_baseline_without_a_champion(database):
    forecasts = forecast_returns(lookback_days=3, symbol=SYMBOL)
    assert forecasts.height > 0
    assert set(forecasts["model_id"]) == {registry.BASELINE_MODEL_ID}
    assert (forecasts["predicted_return_pct"] == 0).all()
