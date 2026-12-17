# Lab 12 · Cross-validate, tune and pick a model

**Time:** 90 minutes · **You will:** score models with time-ordered K-fold cross-validation, count the training runs before you start one, tune several model families in one loop with Bayesian search, pick a winner by a rule written in advance, test it once, and keep its settings.

[All labs](README.md) · Previous: [Lab 11](lab-11-ml-dataset.md) · Next: [Lab 13](lab-13-mlflow.md)

## Why it matters

Lab 11 scored one model on one test period. That's a single, noisy number. Choosing between models and their settings needs more care:

1. **One split is luck.** K-fold cross-validation (CV) scores every candidate on several validation periods and reports the average and the spread.
2. **Tuning is expensive, and the cost is predictable.** Every setting you try is trained K times. Do the maths *before* you press run.
3. **Don't marry one library.** The same loop can tune Ridge, a random forest and gradient boosting, and the data decides.
4. **The test set is used once.** If you look at it while choosing, it stops being a test.

This lab is the [ML lifecycle notebook](../../notebooks/02_ml_lifecycle.ipynb), Sections 8–14, on your data.

---

## Worked example

### 1. Count the fits first

`TimeSeriesSplit(n_splits=5, gap=1)` cuts the training days into five folds that always train on the past and validate on the period right after it:

```text
fold 1: train ████                     validate ░░
fold 2: train ██████                   validate   ░░
fold 3: train ████████                 validate     ░░
fold 4: train ██████████               validate       ░░
fold 5: train ████████████             validate         ░░
```

Each setting is trained once per fold. So the number of model fits is:

| Search | Settings tried | Fits |
| --- | --- | --- |
| Grid: 4 values × 4 values | 16 | 16 × 5 = 80, plus 1 final fit = **81** |
| Grid from the lecture: 16 settings, K = 32 | 16 | 16 × 32 = 512, plus 1 final fit = **513**. The lecture counted the final fit as a 17th round of 32: 17 × 32 = 544 |
| Random or Bayesian, budget 20 | 20 | 20 × 5 = 100, plus 1 = **101** |
| Three model families, 20 trials each | 60 | 3 × 100 = 300, plus 1 = **301** |
| Nested CV: 3 outer folds around the 20-trial search | 3 × 20 | 3 × (100 + 1) = **303** for *one* model |

Grid search cost grows by multiplying: one more setting with 4 values multiplies the fits by 4. Random and Bayesian search cost what you budget. Bayesian search (Optuna's TPE) also *learns*: it tries more settings near the ones that scored well.

### 2. One loop for every model

Create `src/my_pipeline/tune.py`:

```python
"""Cross-validate and tune several models on the same folds, then pick one by a fixed rule."""

import json
import time
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import optuna
from sklearn.ensemble import HistGradientBoostingRegressor, RandomForestRegressor
from sklearn.linear_model import Ridge
from sklearn.metrics import mean_absolute_error
from sklearn.model_selection import TimeSeriesSplit
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

FOLDS = TimeSeriesSplit(n_splits=5, gap=1)


def make_model(name: str, params: dict):
    if name == "ridge":
        return make_pipeline(StandardScaler(), Ridge(**params))
    if name == "random_forest":
        return RandomForestRegressor(**params, n_jobs=-1, random_state=42)
    if name == "hist_gradient_boosting":
        return HistGradientBoostingRegressor(**params, random_state=42)
    raise ValueError(f"unknown model {name}")


def suggest(trial: optuna.Trial, name: str) -> dict:
    """The search space for each model: what Optuna is allowed to try."""
    if name == "ridge":
        return {"alpha": trial.suggest_float("alpha", 1e-3, 100, log=True)}
    if name == "random_forest":
        return {
            "n_estimators": trial.suggest_int("n_estimators", 50, 300, step=50),
            "max_depth": trial.suggest_int("max_depth", 2, 12),
            "min_samples_leaf": trial.suggest_int("min_samples_leaf", 1, 20),
        }
    return {
        "learning_rate": trial.suggest_float("learning_rate", 0.01, 0.3, log=True),
        "max_depth": trial.suggest_int("max_depth", 2, 8),
        "max_iter": trial.suggest_int("max_iter", 50, 400, step=50),
    }


def cv_mae(name: str, params: dict, X: np.ndarray, y: np.ndarray) -> list[float]:
    """Mean absolute error on each time-ordered fold: always train on the past."""
    scores = []
    for train, valid in FOLDS.split(X):
        model = make_model(name, params).fit(X[train], y[train])
        scores.append(mean_absolute_error(y[valid], model.predict(X[valid])))
    return scores


def tune(name: str, X: np.ndarray, y: np.ndarray, n_trials: int = 20) -> dict:
    """Bayesian search (Optuna's TPE) over one model's settings, scored by K-fold CV."""

    def objective(trial: optuna.Trial) -> float:
        folds = cv_mae(name, suggest(trial, name), X, y)
        trial.set_user_attr("folds", folds)
        return float(np.mean(folds))

    started = time.perf_counter()
    study = optuna.create_study(direction="minimize", sampler=optuna.samplers.TPESampler(seed=42))
    study.optimize(objective, n_trials=n_trials)
    folds = study.best_trial.user_attrs["folds"]
    return {
        "model": name,
        "params": study.best_params,
        "cv_mae": round(float(np.mean(folds)), 4),
        "cv_mae_std": round(float(np.std(folds)), 4),
        "fits": n_trials * FOLDS.n_splits,
        "seconds": round(time.perf_counter() - started, 1),
    }


def log_run(path: str, result: dict) -> None:
    """Append one line per tuned model: a hand-made experiment log until MLflow."""
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a") as log:
        log.write(json.dumps({"at": datetime.now(UTC).isoformat(), **result}) + "\n")
```

The important parts:

- **Every model is scored on the same folds**, so the comparison is fair.
- **`make_model` is the only place that knows the libraries.** Adding XGBoost or LightGBM is one more `if` and one more search space, after `uv add --group ml xgboost lightgbm`.
- **The scaler sits inside the pipeline.** It is fitted on each fold's training rows only. Scaling all rows first would leak the validation period's mean into training.
- **`suggest` is the search space.** `log=True` tries small and large values evenly, which suits settings like `alpha` and `learning_rate` that matter by orders of magnitude.
- **`log_run`** appends every result to `data/runs.jsonl`. Keep `data/` out of Git. Next week MLflow replaces this file with a proper tracking server.

### 3. Tune, choose, test once, keep the settings

Create `scripts/lab12.py`:

```python
import json

import optuna
from sklearn.metrics import mean_absolute_error

from my_pipeline.dataset import FEATURES, TARGET, build_examples, read_history, split_by_date
from my_pipeline.tune import log_run, make_model, tune

optuna.logging.set_verbosity(optuna.logging.WARNING)
train, test = split_by_date(build_examples(read_history("data/pipeline.sqlite3", "accra")))
X, y = train.select(FEATURES).to_numpy(), train[TARGET].to_numpy()

MODELS = ["ridge", "random_forest", "hist_gradient_boosting"]  # simplest first
results = []
for name in MODELS:
    result = tune(name, X, y, n_trials=20)
    log_run("data/runs.jsonl", result)
    results.append(result)
    print(
        f"{name:24} CV MAE {result['cv_mae']:.3f} ± {result['cv_mae_std']:.3f}  "
        f"{result['fits']} fits  {result['seconds']} s"
    )

# The rule, written before looking: the lowest CV MAE wins, but a simpler model
# within one standard deviation of it wins instead.
best = min(results, key=lambda r: r["cv_mae"])
close_enough = [r for r in results if r["cv_mae"] <= best["cv_mae"] + best["cv_mae_std"]]
chosen = min(close_enough, key=lambda r: MODELS.index(r["model"]))
print("Chosen:", chosen["model"], chosen["params"])

# Test once: train on all training days with the chosen settings, then score the test days.
model = make_model(chosen["model"], chosen["params"]).fit(X, y)
test_mae = mean_absolute_error(test[TARGET], model.predict(test.select(FEATURES).to_numpy()))
persistence = mean_absolute_error(test[TARGET], test["temp_max_c"])
print(f"Test MAE {test_mae:.3f} °C vs 'tomorrow = today' {persistence:.3f} °C")

# Keep the settings, not the model: retraining with them is cheap and reproducible.
with open("data/champion.json", "w") as file:
    json.dump({**chosen, "test_mae": round(test_mae, 4), "features": FEATURES}, file, indent=2)
```

```sh
uv run --group ml python scripts/lab12.py
```

It takes about a minute. You should see something like:

```text
ridge                    CV MAE 0.684 ± 0.018  100 fits  0.1 s
random_forest            CV MAE 0.755 ± 0.087  100 fits  14.4 s
hist_gradient_boosting   CV MAE 0.825 ± 0.207  100 fits  32.1 s
Chosen: ridge {'alpha': 0.0010221922977737942}
Test MAE 0.652 °C vs 'tomorrow = today' 0.716 °C
```

How to read it:

- **The simplest model won.** On a few hundred daily rows with one strong feature, Ridge beats the tree models, and it runs hundreds of times faster. That's a normal result, not a failure.
- **The ± matters.** Gradient boosting's spread is ten times Ridge's: its score depends heavily on which period it validates on.
- **300 fits ran, and the test set was used once**, after the choice was made.
- **`data/champion.json` holds the settings, not the model.** This is exactly what the workshop's production registry stores: the winning model family, its hyperparameters and its features. The prediction flow retrains with them on the newest data.

## Your turn

> [!TIP]
> **Using AI?** Copy-and-fill prompts for this lab are in [AI prompts](ai-prompts.md#lab-12--cross-validate-tune-and-pick-a-model). You still need to be able to explain every line you commit.

For **your** dataset from Lab 11:

1. **Count first.** Before running anything, write in your README how many fits your search will run: models × trials × folds, plus the final fit.
2. **Tune at least three model families** in one loop, on the same folds. Ridge must be one of them.
3. **Write your selection rule in the README before you run the loop.** Then apply it in code.
4. **Test once.** Compare the test MAE with your Lab 11 baselines.
5. **Save the champion's settings** to a JSON file, and add `data/` to `.gitignore` if it isn't there.
6. **Explain the result** in three sentences: which model won, by how much, and whether the CV spread makes you confident.

Commit:

```sh
git add .
git commit -m "feat(ml): tune several models and keep the champion's settings"
git push
```

## Checkpoint

- [ ] Your README shows the fit-count maths and it matches what ran
- [ ] Every model is cross-validated on the same time-ordered folds
- [ ] The selection rule was written before the results, and the test set was scored once
- [ ] `data/champion.json` holds the model family, settings, features and test score

## How the workshop repo does it

- [`ml/train.py`](../../src/market_data/ml/train.py) has `time_series_folds`, `make_model` for five libraries (Ridge, random forest, histogram gradient boosting, XGBoost and LightGBM), the search spaces in `suggest_params`, `tune` and the `tune_all` loop.
- The [ML lifecycle notebook](../../notebooks/02_ml_lifecycle.ipynb), Sections 9–12, has the fit-count table, grid vs random vs Bayesian search on the same budget, nested CV and the five-model leaderboard.
- [`flows/training.py`](../../src/market_data/flows/training.py) runs the same loop weekly in Prefect Cloud, then applies two production gates (against the zero baseline and the current champion) before it records the winner's hyperparameters in `model_registry`.
- [`flows/prediction.py`](../../src/market_data/flows/prediction.py) reads the champion's hyperparameters, retrains and forecasts every six hours. [MLOPS.md](../MLOPS.md#where-the-model-lives-local-vs-production) explains why production keeps settings rather than model files, until MLflow.

## Stuck?

| Symptom | Fix |
| --- | --- |
| It takes many minutes | Lower `n_trials`, or drop the slowest model while you develop. Your fit count tells you what to expect |
| `ValueError: Too many splits=5 for number of samples` | Not enough training rows. Backfill more history, or use `n_splits=3` |
| Every model ties with the baseline | Possible and honest. Report it. Then check that your features carry information the baseline doesn't already have |
| The test MAE is much worse than the CV MAE | The test period differs from training, or the choice overfit the folds. Note it. Nested CV (below) estimates this gap |
| `ModuleNotFoundError: No module named 'optuna'` | `uv add --group ml optuna`, then run with `uv run --group ml …` |

More fixes: [lab troubleshooting](troubleshooting.md).

## Go further

- **Nested CV.** Wrap the whole `tune` call in an outer `TimeSeriesSplit(n_splits=3)`: tune on each outer training part, score the winner on the outer validation part. The average of those three scores is an honest estimate of the *whole procedure*, tuning included. Count the fits first.
- Add XGBoost or LightGBM to `make_model` with an absolute-error objective, and see whether it changes the winner.
- Plot `study.trials_dataframe()` for one model: does Bayesian search settle near the best values after a few trials?
