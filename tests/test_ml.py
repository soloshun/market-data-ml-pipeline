"""The ML dataset must be point-in-time correct, and models must survive a save and load."""

import math
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from market_data.ingestion import hourly, storage
from market_data.ingestion.validation import validate_hourly_prices
from market_data.ml.dataset import (
    BAR_COLUMNS,
    build_examples,
    load_snapshot,
    save_snapshot,
    synthetic_bars,
)
from market_data.ml.evaluate import chronological_split, score
from market_data.ml.features import FEATURES, add_model_features
from market_data.ml.registry import read_bars

START = datetime(2025, 1, 6, tzinfo=UTC)  # a Monday


def bars_at(hours: list[int], closes: list[float]) -> pl.DataFrame:
    """Bars starting at the given hours after START, with simple prices."""
    return pl.DataFrame(
        {
            "symbol": "XAUUSD-DEMO",
            "bar_start_utc": [START + timedelta(hours=h) for h in hours],
            "open": closes,
            "high": [c + 1 for c in closes],
            "low": [c - 1 for c in closes],
            "close": closes,
            "volume": [100] * len(hours),
        }
    )


@pytest.fixture(scope="module")
def synthetic():
    return synthetic_bars(START, START + timedelta(days=120))


def test_synthetic_bars_pass_silver_and_respect_market_hours(synthetic):
    assert synthetic.columns == BAR_COLUMNS
    assert synthetic.equals(synthetic_bars(START, START + timedelta(days=120)))
    start = synthetic["bar_start_utc"]
    assert (start.dt.hour() != 21).all()
    assert (start.dt.weekday() != 6).all()  # closed all Saturday


def test_examples_use_the_bar_before_the_checkpoint_and_the_close_six_hours_later():
    # Bars 11:00 to 17:00 on Monday. Checkpoint 12:00 uses the 11:00 bar, target is the 17:00 bar.
    examples = build_examples(bars_at(list(range(11, 18)), [100, 101, 102, 103, 104, 105, 110]), [])
    assert examples.height == 1
    row = examples.row(0, named=True)
    assert row["checkpoint_utc"] == START + timedelta(hours=12)
    assert row["input_bar_start_utc"] == START + timedelta(hours=11)
    assert row["target_bar_start_utc"] == START + timedelta(hours=17)
    assert row["target_return_pct"] == pytest.approx(10.0)


def test_examples_skip_missing_targets_and_weekend_checkpoints():
    missing_target = bars_at(list(range(11, 17)), [100.0] * 6)  # no 17:00 bar
    assert build_examples(missing_target, []).is_empty()
    saturday = bars_at([5 * 24 + 11, 5 * 24 + 17], [100.0, 101.0])
    assert build_examples(saturday, []).is_empty()


def test_features_never_look_ahead(synthetic):
    """Changing future bars must not change any feature of an earlier bar."""
    cut = synthetic["bar_start_utc"][1000]
    changed = synthetic.with_columns(
        pl.when(pl.col("bar_start_utc") > cut)
        .then(pl.col(["open", "high", "low", "close"]) * 1.5)
        .otherwise(pl.col(["open", "high", "low", "close"]))
    )
    before = add_model_features(synthetic).filter(pl.col("bar_start_utc") <= cut)
    after = add_model_features(changed).filter(pl.col("bar_start_utc") <= cut)
    assert before.select(FEATURES).equals(after.select(FEATURES))


def test_time_features_place_the_checkpoint_on_a_clock():
    features = add_model_features(bars_at([23], [100.0]))  # feeds Tuesday 00:00
    row = features.row(0, named=True)
    assert (row["hour_sin"], row["hour_cos"]) == pytest.approx((0.0, 1.0))
    assert row["weekday_sin"] == pytest.approx(math.sin(2 * math.pi / 7))


def test_relative_volume_handles_zero_volume():
    bars = bars_at(list(range(30)), [100.0] * 30).with_columns(pl.lit(0).alias("volume"))
    assert add_model_features(bars)["relative_volume"].drop_nulls().to_list() == [1.0] * 11


def test_chronological_split_keeps_targets_out_of_the_test_period(synthetic):
    examples = build_examples(add_model_features(synthetic), FEATURES)
    train, test, test_start = chronological_split(examples)
    assert train["target_bar_start_utc"].max() + timedelta(hours=1) <= test_start
    assert test["checkpoint_utc"].min() == test_start
    assert train.height + test.height <= examples.height


def test_score_reports_mae_rmse_and_direction():
    result = score(np.array([1.0, -1.0, 2.0]), np.array([0.5, 0.5, 2.0]))
    assert result["mae"] == pytest.approx(2 / 3)
    assert result["rmse"] == pytest.approx(math.sqrt((0.25 + 2.25) / 3))
    assert result["hit_rate"] == pytest.approx(2 / 3)
    assert math.isnan(score(np.array([1.0]), np.array([0.0]))["hit_rate"])


def test_snapshot_round_trip_keeps_its_metadata(tmp_path, synthetic):
    path = save_snapshot(synthetic, tmp_path, "synthetic", {"seed": 7})
    bars, metadata = load_snapshot(path)
    assert bars.equals(synthetic)
    assert metadata["rows"] == synthetic.height
    assert metadata["seed"] == 7


@pytest.mark.parametrize("library", ["ridge", "xgboost", "lightgbm"])
def test_tuned_model_predicts_the_same_after_saving_as_text(tmp_path, synthetic, library):
    train = pytest.importorskip("market_data.ml.train")
    examples = build_examples(add_model_features(synthetic), FEATURES)
    X, y = examples.select(FEATURES).to_numpy(), examples["target_return_pct"].to_numpy()
    result = train.tune(library, X, y, n_trials=2, folds=train.time_series_folds(3))
    assert result.fits == 6
    model = train.make_model(library, result.best_params).fit(X, y)
    path = train.save_model(model, library, tmp_path, "model", {"features": FEATURES})
    loaded, metadata = train.load_model(path)
    assert metadata["features"] == FEATURES
    np.testing.assert_allclose(loaded.predict(X), model.predict(X), rtol=1e-5, atol=1e-6)


def test_tune_all_ranks_every_candidate(synthetic):
    train = pytest.importorskip("market_data.ml.train")
    examples = build_examples(add_model_features(synthetic), FEATURES)
    X, y = examples.select(FEATURES).to_numpy(), examples["target_return_pct"].to_numpy()
    results = train.tune_all(train.LIBRARIES, X, y, n_trials=1, folds=train.time_series_folds(2))
    assert sorted(r.library for r in results) == sorted(train.LIBRARIES)
    assert [r.cv_mae_mean for r in results] == sorted(r.cv_mae_mean for r in results)


def test_read_bars_reads_silver_from_sqlite(tmp_path, synthetic):
    path = tmp_path / "bars.sqlite3"
    storage.load_hourly_prices(
        path, synthetic.with_columns(pl.lit(None).alias("_rescued_data")), "fixture"
    )
    window_end = START + timedelta(days=10)
    expected = synthetic.filter(pl.col("bar_start_utc") < window_end)
    assert read_bars(path, "XAUUSD-DEMO", START, window_end).equals(expected)


@pytest.mark.postgres
def test_read_bars_reads_silver_from_postgres():
    url = os.getenv("TEST_DATABASE_URL")
    if not url:
        pytest.skip("Set TEST_DATABASE_URL to a disposable PostgreSQL database.")
    with storage.connect(url) as connection:
        connection.autocommit = True
        exists = connection.execute("SELECT to_regnamespace('market_data') IS NOT NULL").fetchone()
        if exists[0]:
            pytest.fail("Integration tests require a database without the market_data schema.")
        schema = Path(__file__).resolve().parents[1] / "sql" / "schema.sql"
        connection.execute(schema.read_text(), prepare=False)
    try:
        start, end = hourly.FIXTURE_START, hourly.FIXTURE_END
        bars = validate_hourly_prices(
            hourly.read_hourly_fixture(start, end), "XAUUSD-DEMO", start, end
        )
        storage.load_hourly_prices(url, bars, "fixture")
        read = read_bars(url, "XAUUSD-DEMO", start, end)
        assert read.equals(bars.select(BAR_COLUMNS))
    finally:
        with storage.connect(url) as connection:
            connection.execute("DROP SCHEMA market_data CASCADE")
