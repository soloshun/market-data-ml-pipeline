"""Weekly training: tune candidate models, then let the production gate decide.

The steps match the training notebook (notebooks/02_ml_lifecycle.ipynb), Sections 5 to 13.
Production keeps the winning hyperparameters in market_data.model_registry. The prediction
flow retrains with them before each forecast, so no model file has to be stored.
"""

from datetime import UTC, datetime, timedelta

import numpy as np
import polars as pl
from prefect import flow, get_run_logger, task
from prefect.cache_policies import NO_CACHE
from prefect.runtime import deployment

from market_data import config
from market_data.flows._shared import database_target
from market_data.ml import registry
from market_data.ml.dataset import build_examples, git_commit
from market_data.ml.evaluate import score, split_at
from market_data.ml.features import FEATURES, add_model_features
from market_data.ml.train import (
    PRODUCTION_LIBRARIES,
    library_version,
    make_model,
    time_series_folds,
    tune_all,
)


@task(cache_policy=NO_CACHE)
def load_examples(database, symbol: str, history_days: int, now: datetime) -> pl.DataFrame:
    """Read stored Silver bars and build one example per checkpoint (notebook Sections 2 and 5)."""
    bars = registry.read_bars(database, symbol, now - timedelta(days=history_days), now)
    examples = build_examples(add_model_features(bars), FEATURES)
    get_run_logger().info(
        "Built %d examples from %d stored bars, %s to %s.",
        examples.height,
        bars.height,
        bars["bar_start_utc"].min(),
        bars["bar_start_utc"].max(),
    )
    return examples


def available_libraries() -> list[str]:
    """Libraries that import on this worker. A missing system library skips one, not the run."""
    usable = []
    for library in PRODUCTION_LIBRARIES:
        try:
            make_model(library, {})
            usable.append(library)
        except (ImportError, OSError) as exc:
            get_run_logger().warning("Skipping %s, which can't load here: %s", library, exc)
    if not usable:
        raise RuntimeError("No production library can be imported on this worker.")
    return usable


@task(cache_policy=NO_CACHE)
def tune_candidates(train: pl.DataFrame, n_trials: int, seed: int) -> list:
    """Bayesian optimization with time-ordered K-fold CV for every library (notebook Section 12)."""
    X, y = train.select(FEATURES).to_numpy(), train["target_return_pct"].to_numpy()
    results = tune_all(available_libraries(), X, y, n_trials, seed, time_series_folds())
    for result in results:
        get_run_logger().info(
            "%s: CV MAE %.4f ± %.4f after %d fits in %.1f s.",
            result.library,
            result.cv_mae_mean,
            result.cv_mae_std,
            result.fits,
            result.seconds,
        )
    return results


def gate_decision(
    gate_checkpoints: int,
    candidate_mae: float,
    baseline_mae: float,
    champion_mae: float | None,
    min_gate_checkpoints: int,
    baseline_tolerance: float,
    champion_tolerance: float,
) -> tuple[bool, str]:
    """Apply the production gate rules from docs/MLOPS.md.

    Gate 1: the candidate's MAE may be at most baseline_tolerance worse than the zero baseline.
    Gate 2: it may be at most champion_tolerance worse than the current champion.
    A tolerance of 0 means "must be at least as good". A negative one demands a real win.

    Returns:
        Whether to promote the candidate, and the reason in plain words.
    """
    failures = []
    if gate_checkpoints < min_gate_checkpoints:
        failures.append(f"only {gate_checkpoints} gate checkpoints, need {min_gate_checkpoints}")
    if not np.isfinite(candidate_mae):
        failures.append("the candidate produced missing predictions")
    elif candidate_mae > baseline_mae * (1 + baseline_tolerance):
        failures.append(
            f"gate 1: MAE {candidate_mae:.4f} is more than {baseline_tolerance:.0%} worse than "
            f"the zero baseline's {baseline_mae:.4f}"
        )
    if champion_mae is not None and candidate_mae > champion_mae * (1 + champion_tolerance):
        failures.append(
            f"gate 2: MAE {candidate_mae:.4f} is more than {champion_tolerance:.0%} worse than "
            f"the champion's {champion_mae:.4f}"
        )
    if failures:
        return False, "Rejected: " + "; ".join(failures) + "."
    champion = f", champion {champion_mae:.4f}" if champion_mae is not None else ", no champion yet"
    return True, (
        f"Promoted: MAE {candidate_mae:.4f} passed both gates "
        f"(zero baseline {baseline_mae:.4f}{champion})."
    )


def gate_mae(library: str, params: dict, train: pl.DataFrame, gate: pl.DataFrame, seed: int):
    """Train settings on the data before the gate window and score them on the window."""
    model = make_model(library, params, seed).fit(
        train.select(FEATURES).to_numpy(), train["target_return_pct"].to_numpy()
    )
    predicted = model.predict(gate.select(FEATURES).to_numpy())
    return score(gate["target_return_pct"].to_numpy(), predicted)["mae"]


@flow(name="model-training", persist_result=False)
def train_return_model(
    n_trials: int = 30,
    history_days: int = 730,
    gate_days: int = 28,
    min_gate_checkpoints: int = 15,
    baseline_tolerance: float = 0.03,
    champion_tolerance: float = 0.01,
    seed: int = 42,
    symbol: str = config.LIVE_SYMBOL,
    require_db: bool = False,
    database_secret_block: str | None = None,
) -> dict:
    """Train a six-hour return model and send it through the production gate.

    Args:
        n_trials: Optuna trials per library. Each trial costs one fit per fold.
        history_days: How much stored history to learn from.
        gate_days: The most recent days are held out as the gate window. The candidate and the
            champion's settings are both trained on the data before it and scored on it.
        min_gate_checkpoints: Fewer gate checkpoints than this and the candidate is rejected.
        baseline_tolerance: Gate 1. How much worse than the zero baseline the candidate may be.
            Lenient for the classroom. Use 0 or less in a real system.
        champion_tolerance: Gate 2. How much worse than the champion the candidate may be.
        seed: Seed for Optuna and the models, so a rerun makes the same choice.
        symbol: Ticker whose stored hourly bars to use.
        require_db: Require PostgreSQL from DATABASE_URL when there is no Secret block.
        database_secret_block: Name of the Prefect Secret with the PostgreSQL URI.

    Returns:
        The new model_id, its status and the gate's reason.
    """
    logger = get_run_logger()
    database = database_target(require_db, database_secret_block)
    now = datetime.now(UTC)
    examples = load_examples(database, symbol, history_days, now)
    if examples.is_empty():
        raise ValueError("No training examples. Run the hourly ingestion first.")

    gate_start = examples["checkpoint_utc"].max() - timedelta(days=gate_days)
    train, gate = split_at(examples, gate_start)
    results = tune_candidates(train, n_trials, seed)
    best = results[0]

    candidate_mae = gate_mae(best.library, best.best_params, train, gate, seed)
    baseline_mae = score(gate["target_return_pct"].to_numpy(), np.zeros(gate.height))["mae"]
    champion = registry.current_champion(database)
    champion_mae = None
    if champion is not None:
        champion_mae = gate_mae(champion.family, champion.hyperparameters, train, gate, seed)
    promote, decision = gate_decision(
        gate.height,
        candidate_mae,
        baseline_mae,
        champion_mae,
        min_gate_checkpoints,
        baseline_tolerance,
        champion_tolerance,
    )

    model_id = registry.record_model(
        database,
        {
            "model_name": registry.MODEL_NAME,
            "model_family": best.library,
            "train_start_utc": train["checkpoint_utc"].min(),
            "train_end_utc": gate_start,
            "gate_start_utc": gate_start,
            "feature_columns": FEATURES,
            "hyperparameters": best.best_params,
            "metrics": {
                "cv_mae": best.cv_mae_mean,
                "cv_mae_std": best.cv_mae_std,
                "gate_checkpoints": gate.height,
                "gate_candidate_mae": candidate_mae,
                "gate_baseline_mae": baseline_mae,
                "gate_champion_mae": champion_mae,
                "champion_model_id": champion.model_id if champion else None,
                "leaderboard": [
                    {"library": r.library, "cv_mae": r.cv_mae_mean, "fits": r.fits} for r in results
                ],
            },
            "library_version": library_version(best.library),
            "code_revision": deployment.version or git_commit() or "unknown",
            "decision": decision,
        },
        promote,
    )
    logger.info("Model %d (%s): %s", model_id, best.library, decision)
    status = "champion" if promote else "rejected"
    return {"model_id": model_id, "status": status, "decision": decision}
