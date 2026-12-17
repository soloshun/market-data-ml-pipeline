# Lab 13 · Track, register and load models with MLflow

**Time:** 60 minutes · **You will:** run MLflow on your own machine, record every tuning trial as a nested run, package the winning model, register it with a `@champion` alias, and load it back by name.

[All labs](README.md) · Previous: [Lab 12](lab-12-tune-and-select.md)

## Why it matters

In Lab 12 you kept results in `data/runs.jsonl` and the winner's settings in `data/champion.json`. That works for one person and one week. MLflow does the same jobs in a standard way:

| Job | Lab 12, by hand | MLflow |
| --- | --- | --- |
| Remember every attempt | `runs.jsonl` | **Tracking**: parameters, metrics and tags per run, with a UI |
| Group tuning trials | nothing | **Nested runs**: one parent per model, one child per trial |
| Save the model | settings only | **Packaging**: the model, how to load it, and its input signature |
| Mark the production model | `champion.json` | **Registry**: numbered versions and a `@champion` alias |
| Predict | retrain from the settings | `mlflow.pyfunc.load_model("models:/NAME@champion")` |

> [!NOTE]
> **MLflow runs locally in this course.** A shared MLflow server needs a database and file storage that every machine can reach, which we don't host. Production in the workshop repo therefore keeps the same information in a Supabase table instead: settings, metrics and the gate's decision. See [How the workshop repo does it](#how-the-workshop-repo-does-it).

---

## Worked example

### 1. Install MLflow and start the server

```sh
uv add --group ml mlflow
```

Add MLflow's local files to `.gitignore`:

```text
mlflow.db
mlartifacts/
```

Start the server in its own terminal and leave it running:

```sh
uv run --group ml mlflow server --backend-store-uri sqlite:///mlflow.db --artifacts-destination ./mlartifacts --port 5050
```

Open <http://127.0.0.1:5050> and click **Model training** at the top left. MLflow 3 opens on its GenAI pages, which aren't for this lab.

- `mlflow.db` is a SQLite database holding every run's parameters, metrics and tags.
- `mlartifacts/` holds files, such as saved models.
- We use port 5050 because macOS uses port 5000 for AirPlay.

### 2. Track, register and load

Create `scripts/lab13.py`. It reuses `dataset.py` from Lab 11 and `tune.py` from Lab 12 unchanged:

```python
import os

import mlflow
import numpy as np
import optuna
from mlflow import MlflowClient
from mlflow.models import infer_signature
from sklearn.metrics import mean_absolute_error

from my_pipeline.dataset import FEATURES, TARGET, build_examples, read_history, split_by_date
from my_pipeline.tune import FOLDS, cv_mae, make_model, suggest

optuna.logging.set_verbosity(optuna.logging.WARNING)
mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:5050"))
mlflow.set_experiment("weather-tomorrow")
MODEL_NAME = "weather-tomorrow"

train, test = split_by_date(build_examples(read_history("data/pipeline.sqlite3", "accra")))
X, y = train.select(FEATURES).to_pandas(), train[TARGET].to_numpy()
X_test, y_test = test.select(FEATURES).to_pandas(), test[TARGET].to_numpy()

# 1. Tracking with nested runs: one parent per model, one child per Optuna trial.
MODELS = ["ridge", "random_forest", "hist_gradient_boosting"]
best = {}
for name in MODELS:
    with mlflow.start_run(run_name=f"tune-{name}"):

        def objective(trial, name=name):
            params = suggest(trial, name)
            with mlflow.start_run(run_name=f"{name}-trial-{trial.number:02d}", nested=True):
                folds = cv_mae(name, params, X.to_numpy(), y)
                mlflow.log_params(params)
                mlflow.log_metric("cv_mae", float(np.mean(folds)))
            return float(np.mean(folds))

        study = optuna.create_study(sampler=optuna.samplers.TPESampler(seed=42))
        study.optimize(objective, n_trials=10)
        mlflow.log_params({"n_trials": 10, "n_folds": FOLDS.n_splits})
        mlflow.log_metric("best_cv_mae", study.best_value)
        best[name] = (study.best_value, study.best_params)
        print(f"{name:24} best CV MAE {study.best_value:.3f}")

# 2. Packaging: train the winner, test it once, log the model with a signature.
winner = min(best, key=lambda name: best[name][0])
with mlflow.start_run(run_name=f"final-{winner}"):
    model = make_model(winner, best[winner][1]).fit(X, y)
    test_mae = mean_absolute_error(y_test, model.predict(X_test))
    persistence = mean_absolute_error(y_test, test["temp_max_c"])
    mlflow.log_params(best[winner][1])
    mlflow.log_metrics({"test_mae": test_mae, "test_persistence_mae": persistence})
    info = mlflow.sklearn.log_model(
        model, name="model", signature=infer_signature(X_test, model.predict(X_test))
    )
print(f"Winner {winner}: test MAE {test_mae:.3f} °C vs 'tomorrow = today' {persistence:.3f} °C")

# 3. Registry: a new version every run; @champion only if it beats the baseline.
version = mlflow.register_model(info.model_uri, MODEL_NAME)
if test_mae < persistence:
    MlflowClient().set_registered_model_alias(MODEL_NAME, "champion", version.version)
    print(f"Version {version.version} is now @champion")
else:
    print(f"Version {version.version} did not beat the baseline: @champion unchanged")

# 4. Inference: load whatever @champion points at.
champion = mlflow.pyfunc.load_model(f"models:/{MODEL_NAME}@champion")
print("Tomorrow's max for the last 3 test days:", np.round(champion.predict(X_test.tail(3)), 1))
```

Run it in a second terminal, while the server keeps running:

```sh
uv run --group ml python scripts/lab13.py
```

You should see something like:

```text
ridge                    best CV MAE 0.684
random_forest            best CV MAE 0.755
hist_gradient_boosting   best CV MAE 0.832
Winner ridge: test MAE 0.652 °C vs 'tomorrow = today' 0.716 °C
Version 1 is now @champion
Tomorrow's max for the last 3 test days: [31.7 31.4 29.9]
```

### 3. Read it in the UI

Refresh <http://127.0.0.1:5050> and open the `weather-tomorrow` experiment:

1. **Runs.** Three `tune-…` runs. Click **+** on one to see its 10 trials. That's 3 × 10 × 5 folds = 150 model fits, all recorded.
2. **Compare.** Tick a few trials, click **Compare**, and plot `cv_mae` against a setting such as `alpha`.
3. **Packaging.** Open `final-ridge` → **Artifacts** → `model` → `MLmodel`. It says how to load the model and what input columns it expects.
4. **Registry.** Open the **Models** tab → `weather-tomorrow`. Version 1 links back to the run that made it, and carries the alias `@champion`.

Run the script again. You get version 2. Move `@champion` between versions in the UI: that is a rollback, with no code change.

### 4. Optional: serve it as a REST API

```sh
MLFLOW_TRACKING_URI=http://127.0.0.1:5050 uv run --group ml mlflow models serve -m "models:/weather-tomorrow@champion" --port 5051 --env-manager local
```

Any program can now send rows to `http://127.0.0.1:5051/invocations` and get predictions back. The [MLflow notebook](../../notebooks/03_mlflow.ipynb), Section 8, shows the request.

## Your turn

For **your** dataset and models from Labs 11 and 12:

1. Start the MLflow server and add `mlflow.db` and `mlartifacts/` to `.gitignore`.
2. Log every Optuna trial as a nested run under one parent run per model.
3. Log the final model with a signature, and register it under your own model name.
4. Give `@champion` only to a version that beats your baseline. That's your production gate.
5. Load `models:/YOUR_MODEL@champion` and predict your newest rows.
6. Take one screenshot of the nested runs and one of the registered model for your README.

Commit:

```sh
git add .
git commit -m "feat(ml): track, register and load models with MLflow"
git push
```

## Checkpoint

- [ ] The MLflow UI shows one parent run per model, each with its trials nested under it
- [ ] The final run has a `model` artifact with an `MLmodel` file
- [ ] Your model has at least one version, and `@champion` points at one that beats the baseline
- [ ] `mlflow.pyfunc.load_model("models:/…@champion")` predicts without retraining

## How the workshop repo does it

- The [MLflow notebook](../../notebooks/03_mlflow.ipynb) does all of this on gold prices, with XGBoost and LightGBM, the same gate as production, and a REST call.
- **Production keeps MLflow's job in Supabase**, because MLflow isn't hosted for the course. The weekly [`model-training` flow](../../src/market_data/flows/training.py) runs the same tuning loop in Prefect Cloud, applies two production gates, and records the winner's settings, metrics and decision in the `model_registry` table. A partial unique index allows only one `champion`. The six-hourly [`return-forecast` flow](../../src/market_data/flows/prediction.py) reads the champion's settings and retrains before predicting. [MLOPS.md](../MLOPS.md#where-the-model-lives-local-vs-production) compares the two designs.
- With a shared MLflow server, the only change would be in the forecast flow: load `models:/…@champion` instead of retraining.

## Stuck?

| Symptom | Fix |
| --- | --- |
| `Connection refused` | The MLflow server isn't running, or it's on another port. Start it (step 1) |
| Port 5050 is in use | Pick another port in both the server command and `MLFLOW_TRACKING_URI` |
| The UI shows "Send your first trace" | Click **Model training** at the top left |
| `ModuleNotFoundError: No module named 'mlflow'` | `uv add --group ml mlflow`, then run with `uv run --group ml …` |
| `UntrustedTypesFoundException` when logging XGBoost or LightGBM | Use the library's own flavor: `mlflow.xgboost.log_model` or `mlflow.lightgbm.log_model` |
| The UI got messy after many reruns | Stop the server, delete `mlflow.db` and `mlartifacts/`, and start again |

More fixes: [lab troubleshooting](troubleshooting.md).

## Go further

- Log a chart as an artifact with `mlflow.log_figure`, such as predictions against actual values.
- Try `mlflow.sklearn.autolog()` and compare what it records with what you logged by hand.
- Read about a shared tracking server: PostgreSQL for runs and object storage (S3, GCS or Azure Blob) for artifacts. That's what a team would deploy.
