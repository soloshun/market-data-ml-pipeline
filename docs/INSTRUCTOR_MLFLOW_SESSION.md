# Instructor walkthrough · MLflow, then distributed compute · final session

One notebook, [`03_mlflow.ipynb`](../notebooks/03_mlflow.ipynb), and the MLflow UI side by side. Run a cell, then refresh the UI and show what appeared. The notebook follows the lecture slides in order.

## Before class (5 minutes)

Run these from the project folder:

```sh
uv sync --locked --group notebook --group ml
```

```sh
uv run --group ml mlflow server --backend-store-uri sqlite:///mlflow.db --artifacts-destination ./mlartifacts --port 5050
```

1. Open <http://127.0.0.1:5050> and click **Model training** at the top left. MLflow 3 opens on its GenAI pages, which aren't for this class.
2. Open the notebook with the `.venv` kernel. It needs the data snapshot from [the ML lifecycle notebook](../notebooks/02_ml_lifecycle.ipynb), which you already have.
3. To start from an empty UI, stop the server and delete `mlflow.db` and `mlartifacts/` first. Both are ignored by Git.

> [!TIP]
> Port 5000, MLflow's usual port, is used by AirPlay on macOS. That's why we use 5050.

## Run of show

| Slide | Notebook | Run it, then show in the UI | The point to make |
| --- | --- | --- | --- |
| 1. Challenges in traditional ML | Intro table | — | Last session we tracked results in `runs.csv`, kept our own model format and wrote a `model_registry` table. It worked, but we had to build all of it |
| 2. From experimentation to deployment | Intro table | — | Every row of that table is a job MLflow already does |
| 3. Introducing MLflow | §1 Connect | **Experiments**: `gold-6h-return` appears | Experiment = a question. Run = one attempt: parameters in, metrics out, tags for context, artifacts for files. The server is just a database and a folder |
| 4a. Experimentation and tracking | §3 Log one run | Open `ridge-alpha-1`: Parameters, Metrics, click `fold_mae` for its chart, Tags. Select two runs → **Compare** | Three lines of code replace our CSV. The `data.snapshot` tag records which data was used |
| 4a. (nested runs) | §4 Nested runs | Expand **+** on `tune-xgboost`: 10 child runs. **Chart** view: `cv_mae` per trial | Count first: 3 models × 10 trials × 5 folds = 150 fits. Parent = model search, child = trial. Nested CV has the same shape: outer fold = parent, inner search = children |
| 4a. (compare) | §5 Leaderboard | Sort the table by `best_cv_mae` | `search_runs` is the UI's search box in code, so a pipeline can choose its own winner |
| 4b. Model packaging | §6 Log the model | `final-…` run → **Artifacts** → `model` → open `MLmodel` | The package is the model file, how to load it (the *flavor*), the input **signature**, and the library versions. Any MLflow tool can load it |
| 4c. Model registration | §7 Register | **Models** tab → `gold-6h-return` → version 1 with alias `@champion` and tag `gate` | The alias is our `status = 'champion'` row. Promote or roll back by moving it, with no code change |
| 4d. Serving and inference | §8 Serve | Show the second terminal running `mlflow models serve`, then the REST answer | Batch: `load_model("models:/…@champion")`. Real time: the same model behind `/invocations`. Both give the same numbers |
| 5. Putting it all together | §9 Table | — | In production, training moves `@champion` after the gate, and the forecast flow loads it instead of retraining. Production now runs **exactly** the model the gate tested |
| 6. Conclusion and Q&A | — | — | Then distributed compute, below |

**Live demo to try:** run the notebook again. You get version 2 and 36 more runs. In **Models**, move `@champion` between versions to show a rollback.

Start the REST server for §8 in a second terminal:

```sh
MLFLOW_TRACKING_URI=http://127.0.0.1:5050 uv run --group ml mlflow models serve -m "models:/gold-6h-return@champion" --port 5051 --env-manager local
```

## What to say about the result

On real gold prices the winner (LightGBM) has a test MAE of about 0.523, against 0.520 for "predict zero". It passes the lenient 3 % classroom gate, but it doesn't really beat the baseline. That's honest. MLflow doesn't make a model better. It makes every attempt visible, comparable and reproducible.

## Distributed compute, high level (10 minutes)

Use our numbers. Section 4 ran 150 model fits one after another on one machine.

| Idea | In one sentence | Where it fits here |
| --- | --- | --- |
| **Embarrassingly parallel** | Independent jobs can run at the same time on different cores or machines | Each Optuna trial and each CV fold is independent. Optuna can run trials in parallel with `n_jobs`, or many workers sharing one database |
| **Scale up vs scale out** | A bigger machine, or more machines | Our data is about 12,000 hourly bars. One laptop is enough. Scale out when data or the number of jobs outgrows one machine |
| **Data parallel** | Split the *data* across machines, and each processes its part | Spark, Dask or Ray for feature building on billions of rows |
| **Task parallel** | Split the *jobs* across machines | Ray Tune or Optuna workers for hyperparameter search. Prefect can run many flow runs at once on a work pool |
| **The cost** | Coordination, network transfer and harder debugging | Parallelism only pays when the work per job is big compared with that overhead |

The rule of thumb for students: **make it correct on one machine first, measure, and only then distribute the slow part.**

## If something goes wrong

| Problem | Fix |
| --- | --- |
| `Connection refused` on port 5050 | The MLflow server isn't running. Start it (Before class, command 2) |
| The UI shows "Send your first trace" | You're in the GenAI view. Click **Model training** at the top left |
| §2 fails with `IndexError` | There's no data snapshot yet. Run Section 2 of the ML lifecycle notebook once |
| §8 says the model server isn't running | Start `mlflow models serve` (above), wait for `Listening at`, rerun the cell |
| `RESOURCE_ALREADY_EXISTS` or a new version each time | Normal. Each run of §7 registers a new version |
