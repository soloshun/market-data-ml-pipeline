"""Candidate models, time-aware cross-validation, Optuna tuning, and models saved as text.

Needs the ml dependency group: uv sync --group ml
"""

import json
import time
from dataclasses import dataclass
from importlib.metadata import version
from pathlib import Path

import numpy as np
import optuna
from sklearn.ensemble import HistGradientBoostingRegressor, RandomForestRegressor
from sklearn.linear_model import Ridge
from sklearn.model_selection import TimeSeriesSplit
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from market_data.ml.evaluate import score

# Every candidate the notebook's leaderboard can try. Production trains PRODUCTION_LIBRARIES.
LIBRARIES = ("ridge", "random_forest", "hist_gradient_boosting", "xgboost", "lightgbm")
# Models that can be saved as text, and so stored in a database column.
TEXT_LIBRARIES = ("ridge", "xgboost", "lightgbm")
PRODUCTION_LIBRARIES = ("xgboost", "lightgbm")
PACKAGES = {"ridge": "scikit-learn", "xgboost": "xgboost", "lightgbm": "lightgbm"}


def time_series_folds(n_splits: int = 5) -> TimeSeriesSplit:
    """Folds that always validate on checkpoints after the ones they train on.

    gap=1 skips one checkpoint between training and validation. Each target ends at the next
    checkpoint, so without the gap the last training target would overlap the validation period.
    """
    return TimeSeriesSplit(n_splits=n_splits, gap=1)


def make_model(library: str, params: dict, seed: int = 42):
    """Create an untrained model.

    The boosting libraries use an absolute-error objective, because the metric is MAE.
    n_jobs=1 keeps results identical from run to run.

    Args:
        library: One of LIBRARIES.
        params: Hyperparameters for that library.
        seed: Random seed.

    Returns:
        A scikit-learn compatible regressor.
    """
    if library == "ridge":
        return make_pipeline(StandardScaler(), Ridge(**params))
    if library == "random_forest":
        return RandomForestRegressor(random_state=seed, n_jobs=1, **params)
    if library == "hist_gradient_boosting":
        return HistGradientBoostingRegressor(loss="absolute_error", random_state=seed, **params)
    if library == "xgboost":
        import xgboost as xgb

        return xgb.XGBRegressor(
            objective="reg:absoluteerror", random_state=seed, n_jobs=1, **params
        )
    if library == "lightgbm":
        import lightgbm as lgb

        return lgb.LGBMRegressor(
            objective="l1", random_state=seed, n_jobs=1, deterministic=True, verbose=-1, **params
        )
    raise ValueError(f"Unknown library {library!r}. Use one of {LIBRARIES}.")


def suggest_params(trial: optuna.Trial, library: str) -> dict:
    """The search space Optuna explores for each library."""
    if library == "ridge":
        return {"alpha": trial.suggest_float("alpha", 1e-3, 1e3, log=True)}
    if library == "random_forest":
        return {
            "n_estimators": trial.suggest_int("n_estimators", 100, 300, step=50),
            "max_depth": trial.suggest_int("max_depth", 2, 8),
            "min_samples_leaf": trial.suggest_int("min_samples_leaf", 10, 100),
            "max_features": trial.suggest_float("max_features", 0.3, 1.0),
        }
    if library == "hist_gradient_boosting":
        return {
            "max_iter": trial.suggest_int("max_iter", 50, 400),
            "learning_rate": trial.suggest_float("learning_rate", 0.01, 0.2, log=True),
            "max_leaf_nodes": trial.suggest_int("max_leaf_nodes", 4, 31),
            "min_samples_leaf": trial.suggest_int("min_samples_leaf", 10, 100),
            "l2_regularization": trial.suggest_float("l2_regularization", 1e-3, 10.0, log=True),
        }
    shared = {
        "n_estimators": trial.suggest_int("n_estimators", 50, 400),
        "learning_rate": trial.suggest_float("learning_rate", 0.01, 0.2, log=True),
        "subsample": trial.suggest_float("subsample", 0.5, 1.0),
        "colsample_bytree": trial.suggest_float("colsample_bytree", 0.5, 1.0),
        "reg_lambda": trial.suggest_float("reg_lambda", 1e-3, 10.0, log=True),
    }
    if library == "xgboost":
        return shared | {
            "max_depth": trial.suggest_int("max_depth", 2, 6),
            "min_child_weight": trial.suggest_float("min_child_weight", 1.0, 20.0, log=True),
        }
    if library == "lightgbm":
        return shared | {
            "num_leaves": trial.suggest_int("num_leaves", 4, 31),
            "min_child_samples": trial.suggest_int("min_child_samples", 10, 100),
            "subsample_freq": 1,
        }
    raise ValueError(f"Unknown library {library!r}. Use one of {LIBRARIES}.")


def cross_validate(
    library: str, params: dict, X: np.ndarray, y: np.ndarray, folds, seed: int = 42
) -> np.ndarray:
    """Train on each fold's past and score it on the fold's future.

    Returns:
        The validation MAE of every fold.
    """
    maes = []
    for train_index, valid_index in folds.split(X):
        model = make_model(library, params, seed).fit(X[train_index], y[train_index])
        maes.append(score(y[valid_index], model.predict(X[valid_index]))["mae"])
    return np.array(maes)


@dataclass
class TuningResult:
    """What one library's tuning produced."""

    library: str
    best_params: dict
    cv_mae_mean: float
    cv_mae_std: float
    fold_maes: list[float]
    trials: int
    fits: int
    seconds: float
    study: optuna.Study


def tune(
    library: str, X: np.ndarray, y: np.ndarray, n_trials: int = 30, seed: int = 42, folds=None
) -> TuningResult:
    """Search hyperparameters with Bayesian optimization (Optuna's TPE sampler) and K-fold CV.

    Every trial is scored on the same time-ordered folds, so libraries are compared fairly.
    The cost is n_trials x n_splits model fits.

    Args:
        library: One of LIBRARIES.
        X: Training features, oldest first.
        y: Training targets.
        n_trials: Budget. Use the same number for every library.
        seed: Seed for the sampler and the models.
        folds: Cross-validation splitter. Defaults to time_series_folds().

    Returns:
        The best parameters, their mean and spread of fold MAE, and the Optuna study.
    """
    folds = folds or time_series_folds()

    def objective(trial: optuna.Trial) -> float:
        maes = cross_validate(library, suggest_params(trial, library), X, y, folds, seed)
        trial.set_user_attr("fold_maes", maes.tolist())
        return float(maes.mean())

    optuna.logging.set_verbosity(optuna.logging.WARNING)
    study = optuna.create_study(
        direction="minimize",
        sampler=optuna.samplers.TPESampler(seed=seed),
        study_name=f"{library}-six-hour-return",
    )
    started = time.perf_counter()
    study.optimize(objective, n_trials=n_trials)
    fold_maes = study.best_trial.user_attrs["fold_maes"]
    return TuningResult(
        library=library,
        best_params=suggest_params(optuna.trial.FixedTrial(study.best_params), library),
        cv_mae_mean=float(np.mean(fold_maes)),
        cv_mae_std=float(np.std(fold_maes)),
        fold_maes=fold_maes,
        trials=n_trials,
        fits=n_trials * folds.get_n_splits(),
        seconds=time.perf_counter() - started,
        study=study,
    )


def tune_all(
    libraries, X: np.ndarray, y: np.ndarray, n_trials: int = 30, seed: int = 42, folds=None
) -> list[TuningResult]:
    """Tune every library with the same folds, budget and seed, best first.

    Returns:
        One TuningResult per library, sorted by cross-validated MAE.
    """
    folds = folds or time_series_folds()
    results = [tune(library, X, y, n_trials, seed, folds) for library in libraries]
    return sorted(results, key=lambda result: result.cv_mae_mean)


def model_to_text(model, library: str) -> str:
    """Save a fitted model as text, so it can live in a file or a database column.

    XGBoost saves JSON, LightGBM saves its model string, and Ridge saves its scaler and
    coefficients as JSON.
    """
    if library == "xgboost":
        return model.get_booster().save_raw("json").decode()
    if library == "lightgbm":
        return model.booster_.model_to_string()
    if library == "ridge":
        scaler, ridge = model[0], model[-1]
        return json.dumps(
            {
                "mean": scaler.mean_.tolist(),
                "scale": scaler.scale_.tolist(),
                "coef": ridge.coef_.tolist(),
                "intercept": float(ridge.intercept_),
            }
        )
    raise ValueError(f"{library} can't be saved as text. Use one of {TEXT_LIBRARIES}.")


class TextModel:
    """A model loaded from text, ready to predict."""

    def __init__(self, text: str, library: str):
        self.library = library
        if library == "xgboost":
            import xgboost as xgb

            self._model = xgb.XGBRegressor()
            self._model.load_model(bytearray(text, "utf-8"))
        elif library == "lightgbm":
            import lightgbm as lgb

            self._model = lgb.Booster(model_str=text)
        elif library == "ridge":
            self._ridge = json.loads(text)
        else:
            raise ValueError(f"{library} can't be loaded from text. Use one of {TEXT_LIBRARIES}.")

    def predict(self, X: np.ndarray) -> np.ndarray:
        """Forecast six-hour returns (percent), with columns in the training order."""
        if self.library == "ridge":
            p = self._ridge
            scaled = (np.asarray(X, dtype=float) - np.array(p["mean"])) / np.array(p["scale"])
            return scaled @ np.array(p["coef"]) + p["intercept"]
        return np.asarray(self._model.predict(X), dtype=float)


def library_version(library: str) -> str:
    """The installed version of the package that trained the model. Load with the same one."""
    return version(PACKAGES[library])


def save_model(model, library: str, directory: Path, name: str, metadata: dict) -> Path:
    """Write a model as text, with a metadata file describing how it was made.

    Args:
        model: A fitted model from make_model.
        library: One of TEXT_LIBRARIES.
        directory: Folder for the files. data/ml/ is ignored by Git.
        name: File name without a suffix. Writes NAME.txt and NAME.meta.json.
        metadata: Features, parameters, metrics, training window and snapshot.

    Returns:
        Path of the metadata file.
    """
    directory.mkdir(parents=True, exist_ok=True)
    (directory / f"{name}.txt").write_text(model_to_text(model, library))
    meta = directory / f"{name}.meta.json"
    full = {"library": library, "library_version": library_version(library), **metadata}
    meta.write_text(json.dumps(full, indent=2, default=str) + "\n")
    return meta


def load_model(metadata_path: Path) -> tuple[TextModel, dict]:
    """Load a model written by save_model, with its metadata."""
    metadata = json.loads(metadata_path.read_text())
    text = metadata_path.with_name(metadata_path.name.removesuffix(".meta.json") + ".txt")
    return TextModel(text.read_text(), metadata["library"]), metadata
