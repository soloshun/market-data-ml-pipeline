# Market Data ML Pipeline roadmap

By the end of the workshop, students should be able to trace a gold futures forecast from the source bars through training, evaluation, and a saved batch prediction. They should also be able to explain when this workload fits on one machine and when a distributed engine would help.

Checked items exist in the project. Unchecked items are class demos or planned work. Cloud release steps are called out separately from code that is ready on `dev`.

**Guiding rule:** keep every step runnable on a laptop with free tiers. Add one new idea at a time and reuse what already exists. For example, new features go into the existing Gold table, and the prediction flow copies the ingestion flow's structure.

**Industry standard, small scale.** Students should recognise every tool on a professional ML platform such as Databricks, but we only build what fits on a laptop. The rest is taught as theory, so they know what it is and when they'd reach for it.

| Build in class, small scale | Discuss, so students know when they'd need it |
| --- | --- |
| Bayesian tuning with Optuna and time-series cross-validation, XGBoost vs LightGBM | Grid and random search, plain K-fold, and why Bayesian is the default |
| MLflow on SQLite, with Optuna trials as nested runs and a registry alias | Managed MLflow on Databricks |
| Supabase model registry, weekly training and the production gate | Blue-green, canary and A/B rollouts |
| Gold as an offline feature store, with point-in-time features | Feature store products, and online, streaming and on-demand features |
| PSI drift checks and rolling error vs the baseline | Full drift suites and Lakehouse Monitoring profiles |
| pandas vs Polars vs local PySpark benchmark | Spark ML pipelines, `CrossValidator`, `applyInPandas`, Spark vs Ray, Ray Tune |

| Sprint | Lecture | What it covers | Main guide | Status |
| --- | --- | --- | --- | --- |
| 1 | **Data engineering and DataOps** | Ingest, validate, store, orchestrate, release | [Theory slides](https://gamma.app/docs/Theory-Working-Pipeline-s6v9hogx9py3t3s), [notebook](../notebooks/01_historical_ingestion.ipynb) | Wrapping up |
| 2 | **End-to-end ML lifecycle** | Dataset, EDA, features, XGBoost and LightGBM, tuning | [MLOPS.md](MLOPS.md) | Planned |
| 3 | **Automations using MLflow** | Tracking, registry, deployment strategies, scheduled prediction | [MLOPS.md](MLOPS.md#deployment-strategies) | Planned |
| 4 | **Distributed vs single-thread compute** | Spark, pandas vs Polars, when to distribute | Notebook Section 7 | Partly built |
| 5 | **Business dashboard with AI coding agents** *(optional)* | A Next.js dashboard over everything built so far | [Sprint 5](#sprint-5--business-dashboard-with-ai-coding-agents-optional) | Optional |

## Session calendar

| Session | Plan | Roadmap |
| --- | --- | --- |
| Tuesday, Nov 17 | Merge [PR #2](https://github.com/soloshun/market-data-ml-pipeline/pull/2) live, show the new Prefect schedule, and leave time for questions. Show the `protect-main` ruleset and how a failing dependency audit blocks the merge until it is fixed. | Sprint 1 wrap-up |
| Thursday, Nov 19 | Give students most of the session to share what they built. Close with a short MLOps introduction, with no coding. | Student projects, Sprint 2 framing |
| Tuesday, Nov 24 | Theory: the end-to-end ML lifecycle, from problem framing to monitoring. | Sprint 2 |
| Thursday, Nov 26 | Theory: EDA, feature engineering, validation, grid, random and Bayesian search, K-fold. | Sprint 2 |
| Tuesday, Dec 1 | Theory: cross-validation, nested CV, deployment and serving types, monitoring and drift, retraining and the production gate. | Sprints 2–3 |
| Thursday, Dec 3 | Practical, 2 hours: walk through the [ML lifecycle notebook](../notebooks/02_ml_lifecycle.ipynb), then release the training and prediction flows live through a PR. See the [ML session guide](INSTRUCTOR_ML_SESSION.md). | Sprints 2–3 |
| Next week | MLflow: one hour of theory, then practice. Track the notebook's runs and register a model locally. | Sprint 3 |

```mermaid
flowchart LR
    A["Data engineering<br/>and DataOps"] --> B["End-to-end<br/>ML lifecycle"]
    B --> C["Automations<br/>using MLflow"]
    C --> D["Distributed vs<br/>single-thread compute"]
    D -.-> E["Optional: business<br/>dashboard"]
```

**Where it ends up:** every weekday at 00:00, 06:00, 12:00 and 18:00 (Accra = UTC), ingestion loads the latest completed hourly bars. A few minutes after it finishes, a prediction flow forecasts the next six hours and stores the forecast. When the six hours have passed, the forecast is scored against what actually happened.

```mermaid
flowchart LR
    I["hourly-ingestion<br/>00, 06, 12, 18 UTC"] -->|"completes"| P["prediction flow<br/>6-hour forecast"]
    P --> F[("hourly_forecasts")]
    I -->|"6 hours later the target bar arrives"| S["score forecasts"]
    S --> F
```

## Sprint 1 · Data engineering and DataOps

- [x] **Foundations.** The [Theory → Working Pipeline slides](https://gamma.app/docs/Theory-Working-Pipeline-s6v9hogx9py3t3s) cover pipeline anatomy, batch vs streaming vs incremental, medallion storage, data quality, history tracking, ETL vs ELT and the dev-to-prod workflow. The [concepts map](CONCEPTS.md) links each idea to the code.
- [x] **Local daily lesson.** Run the [ingestion notebook](../notebooks/01_historical_ingestion.ipynb) or the CLI with synthetic `XAUUSD-DEMO` data. Inspect Bronze Parquet and its metadata, validate prices with Polars for Silver, and calculate trailing features for Gold. Query Silver and Gold in SQLite.
- [x] **Hourly cloud ingestion.** The released Prefect flow fetches completed Yahoo Finance `GC=F` bars and writes hourly Silver and Gold to Supabase. Silver is the first stored layer in this path. The local daily lesson remains available without cloud accounts.
- [x] **Operate and recover.** Read Prefect logs and task states, retry temporary fetch failures, and fail invalid batches before storage. Use the latest saved bar and a short overlap to catch up after a missed run. Replay an older range explicitly and rerun it without duplicating keys. Silver and Gold commit together.
- [x] **Handle changes at the source.** The [schema drift lesson](SCHEMA_DRIFT.md) covers the kinds of drift and four responses: rescue, fail fast, quarantine and evolve. Hourly Silver persists `_rescued_data` on `dev`. Apply the [additive Supabase schema change](DEPLOYMENT.md#2-set-up-supabase) before releasing it. Quarantine is a notebook exercise.
- [x] **Verify, release, and protect credentials.** The locked `uv` environment and fixture tests support local rehearsals. Develop on `dev`, review a release PR into `main`, and use GitHub Actions to run checks and release to Prefect when enabled. Store the Supabase URI in a Prefect Secret block and the Prefect key in GitHub Actions secrets. See the [deployment guide](DEPLOYMENT.md), which shows both terminal and UI routes.
- [x] **Security gate.** On every PR into `main`, the dependency audit fails the checks when a locked package has a known vulnerability. A finding that doesn't apply can be accepted only through a reviewed waiver that expires within 90 days. See the [security walkthrough](SECURITY.md#when-the-audit-fails-triage-first).
  - [x] Turn on the `protect-main` ruleset ([SECURITY.md §4](SECURITY.md#4-make-the-security-check-block-the-merge)). Without it, a failing check doesn't stop the Merge button.
- [ ] **Finish the code walkthrough.** Cover the remaining modules with the [reading order](ARCHITECTURE.md#read-the-code-in-this-order). Leave some parts for students to discover through the [warm-up exercises](STUDENT_ASSIGNMENT.md#part-1--warm-up-exercises).
- [x] **Class wrap-up: push to production.** Used the [schedule PR](https://github.com/soloshun/market-data-ml-pipeline/pull/2) to move from 06:00 and 12:00 daily to 00:00, 06:00, 12:00 and 18:00 on weekdays in Accra. Review the diff, watch **checks**, merge, watch **deploy**, then compare the deployed commit and schedule in Prefect. Show how to pause or resume and inspect a catch-up run. If time allows, demonstrate a scoped failure alert. Leave time for questions and [student projects](STUDENT_ASSIGNMENT.md).

- [x] **Lab sessions.** Students asked for a guided path to build their *own* pipeline. The [labs](labs/README.md) go from machine setup through a Prefect hello world, Bronze, Silver, Gold, orchestration, production on Supabase with CI/CD, and hardening. A tested weather example runs alongside, and each lab has a "Your turn" step and troubleshooting. MLOps labs 11–15 follow the next sprints.

**Show at the end:** Re-run an ingestion window, explain why the same keys remain unique, and trace one record from its source through Silver and Gold.

## Sprint 2 · End-to-end ML lifecycle

Begin with a short walkthrough and discussion. Trace acquisition and cleaning back to Sprint 1, then explain what changes when a dataset needs to answer a prediction question. Build the training notebook in the coding session.

- [x] **Frame the problem.** Predict the six-hour percentage return of `GC=F` at each weekday checkpoint (00:00, 06:00, 12:00, 18:00 UTC). For a noon prediction, use only completed bars, the last one starting at 11:00, and aim at the close of the bar ending at 18:00. To show a price, multiply the latest close by one plus the predicted return. Returns are easier to model than raw prices because their scale doesn't drift with the gold price. Skip historical examples when the exact target is missing. Six observed rows can span more than six clock hours.
- [x] **Assemble and explore the dataset.** Join hourly Silver and Gold as shown in the [MLOps handoff](MLOPS.md). Freeze the input snapshot and record its source, query, and date range. Plot closes and returns, inspect gaps and warm-up nulls, and count usable examples at each checkpoint. Stored bars can include provider revisions, so the snapshot alone does not prove what was available historically at every checkpoint. Prepare a longer synthetic hourly sample for anyone without Supabase access. The short ingestion fixture is only for smoke tests.
- [x] **Explore before modelling (EDA).** Plot the distribution of six-hour returns and compare it with a normal curve. Gold has fat tails. Check autocorrelation of returns at lags 1–24, average volatility by hour of day and day of week, and where the gaps and market closures fall. Each finding should suggest a feature or rule out an idea. Keep the plots in the training notebook so the reasons behind the feature choices are recorded.
- [ ] **Add features in Gold, not in the notebook.** Extend `build_hourly_features` so training and prediction use the same code. This avoids training/serving skew, where the model sees features computed one way in training and another way in production. Every feature must be trailing, using only the current and earlier bars. Keep it small: the [feature list in MLOPS.md](MLOPS.md#features-to-try) has eight candidates, each with the reason it might help. It also explains **cyclical time features** with a picture of what the model sees with and without them.

  Adding columns to `hourly_features` is a deliberate **schema evolution**. Update both SQL schemas, the upsert and the tests together, as described in [SCHEMA_DRIFT.md](SCHEMA_DRIFT.md#step-5--evolve-the-schema-on-purpose). Compare the model with and without the new features on the same validation dates.
- [x] **Learn the tuning methods, then use the standard one.** Explain manual, grid, random and Bayesian search, and K-fold cross-validation. Then explain why shuffled K-fold leaks the future on time series, and how the time-ordered version with a gap fixes it. Build with **Bayesian optimization in Optuna**. See [MLOPS.md](MLOPS.md#hyperparameter-tuning-the-industry-standard).
- [x] **Tune XGBoost and LightGBM side by side, then pick one.** Start with a zero-return baseline. Then run Optuna on both libraries with the same features, the same `TimeSeriesSplit` folds, the same metric (mean absolute error), the same seed and the same budget, for example 30 trials each. Put the results in one comparison table: cross-validated MAE with its spread across folds, RMSE, directional hit rate, training time, and the improvement over the baseline. Pick the model with the lower MAE. If the two are within one standard deviation of each other, prefer the faster or simpler one. Score the chosen model once on an untouched test period at the end. If neither beats the baseline, show the results anyway and keep the baseline as the default. That outcome is a useful lesson too.

**Show at the end:** One notebook that recreates the examples, explains one input-to-target row, and reports baseline, XGBoost and LightGBM scores on the same dates. **Done:** the [ML lifecycle notebook](../notebooks/02_ml_lifecycle.ipynb). It also counts the model fits for every tuning method, runs nested CV, and loops over five candidate models. The new features live in [`ml/features.py`](../src/market_data/ml/features.py) for now. Moving them into the Gold table is still open, below.

## Sprint 3 · Automations using MLflow

Use this session to answer three questions: What was trained? Which version should run? How will we know when it stops working? Locally we answer them with MLflow. In production we copy the same ideas into a Supabase table, because Prefect Managed workers have no MLflow server. See [where the model lives](MLOPS.md#where-the-model-lives-local-vs-production). The lecture order: challenges in traditional ML → from experimentation to deployment → MLflow → tracking, packaging, registration, serving and inference → putting it all together.

- [ ] **Show the problem first.** Open the Sprint 2 notebook and ask: which settings produced the best score last week? Which data was it trained on? Without tracking, nobody knows. This is the "challenges in traditional ML" slide, made concrete.
- [ ] **Track runs with MLflow.** Run [MLflow Tracking on local SQLite](https://mlflow.org/docs/latest/ml/tracking/tutorials/local-database/) with a local artifacts folder, so no server is needed. Give each library a parent run and log every Optuna trial as a **nested** child run, so the UI groups the trials under their model. Record the snapshot ID, split dates, feature list, hyperparameters, metrics and git commit. Compare runs in the MLflow UI. If MLflow setup fails in class, a small CSV run table keeps the lesson moving.
- [ ] **Package and register.** Log the chosen model with its MLflow flavor (`mlflow.xgboost` or `mlflow.lightgbm`), together with an input signature listing the expected feature columns. Register it in the **Model Registry** and give the chosen version the alias `champion`. Prediction code loads `models:/<name>@champion`, so promoting a new version only means moving the alias. For the Prefect exercise, pass hyperparameters through a configuration block, kept separate from the model artifact and its version.
- [x] **Production model registry in Supabase.** Built as a **hyperparameter registry**: `market_data.model_registry` stores one row per training run with the winning settings, feature list, metrics, git commit, status and the gate's decision. A partial unique index guarantees at most one `champion`. The prediction flow retrains with the champion's settings, so no model file is stored in production. Storing the trained model itself, and deploying exactly what was tested, is the MLflow session's version. See [MLOPS.md](MLOPS.md#where-the-model-lives-local-vs-production).
- [x] **Weekly training flow with a production gate.** A Prefect deployment runs every Saturday at 02:00 (`0 2 * * 6`), while the market is closed. It tunes XGBoost and LightGBM with Optuna, using the same seed and trial budget as in class, and keeps the better one as the candidate. Then it trains the candidate's and the champion's settings on the same data, scores both and the zero-return baseline on the last four weeks, and applies the [gate rules](MLOPS.md#the-production-gate). The tolerances are lenient for class (3 % against the baseline, 1 % against the champion) and are flow parameters. A winner becomes `champion` and the old one is retired, in one transaction. A loser is saved as `rejected` with the reason. Add `xgboost`, `lightgbm`, `scikit-learn` and `optuna` to `prefect.yaml` with the same pins as `uv.lock`. `test_deployment.py` checks this.
- [ ] **Deployment strategies (theory).** Before automating anything, discuss how a new model version reaches production safely: blue-green, canary, shadow and A/B testing. See [MLOPS.md](MLOPS.md#deployment-strategies). The weekly gate is a simple form of **blue-green** with an offline test. **Shadow** is the natural next step: the newest rejected or candidate model also predicts every live checkpoint, and it is promoted only after it scores better on real forecasts. Setting the previous model back to `champion` is the rollback.
- [x] **Serve: batch first, real-time as a demo.** The `return-forecast` flow reads the champion's settings, retrains on stored history, and forecasts every checkpoint since the last run. Without a champion it forecasts the zero-return baseline (`model_id` 0). Each forecast records the symbol, checkpoint, target bar, `model_id`, predicted return and price, and whether it was backfilled, keyed by `(symbol, checkpoint_utc, model_id)`. Reruns never overwrite a forecast. *Still to do next week:* load `models:/<name>@champion` from MLflow locally, and optionally show `mlflow models serve` to contrast real-time REST serving with batch.
- [ ] **Run it after ingestion.** *The simple option is live:* `six-hour-forecast` runs on a cron 10 minutes after each ingestion run (`10 */6 * * 1-5`). The sturdier option is a Prefect **deployment trigger** that starts prediction when `hourly-ingestion` completes. Comparing the two makes a good discussion: what happens to each when ingestion runs late? Training keeps its own weekly schedule and never runs on the ingestion schedule.
- [x] **Automatic backfill for a near-real-time pipeline.** If the prediction flow misses checkpoints, for example after an outage, the next run should find checkpoints that have bars but no forecast and fill them in. It uses only the features available at each checkpoint (point-in-time), just as ingestion catch-up uses a watermark. Mark these forecasts as backfilled (`predicted_at` later than the checkpoint) so they are evaluated separately. A backfilled forecast never *could* have been used live. Forecasts are append-only: when a bar is revised later, keep the original forecast as it was made.
- [ ] **Monitor and maintain.** *Started:* the prediction flow fills in the actual return once the target bar arrives (late-arriving labels) and logs each model's live MAE next to the baseline's. Start with data freshness, missing inputs and failed runs. Then compare recent error with the baseline, and compute PSI for a few features and for the predictions. See [monitoring and drift](MLOPS.md#monitoring-and-drift) for the monitoring types and drift metrics. Explain the difference between schema drift (fields changed), data drift (input values shifted), concept drift (the input-to-target relationship changed) and performance drift (errors worsened). Use those checks to decide when to investigate or retrain.

**Show at the end:** Take one saved prediction and trace it back to the exact model, its training run and its input window. Then show the gate rejecting a model that didn't beat the champion, with the reason stored in `model_registry`. AWS hosting, a permanent MLflow server, and a public inference API are discussion topics or extensions.

## Sprint 4 · Distributed vs single-thread compute

Lecture order: what Spark is and how it works → why it was created → when and when not to use it → case study: scanning table sizes across Databricks workspaces → solutions and a performance comparison → conclusions → classroom benchmark.

- [ ] **Teach the execution model.** Explain what the driver, executors, partitions and shuffle do, and how Spark builds a lazy plan, much like Polars' `scan_parquet` in notebook Section 7. Show how work can use several cores on one machine before showing what changes across machines. [Spark cluster overview](https://spark.apache.org/docs/latest/cluster-overview.html)
- [ ] **Explain why Spark exists.** Hadoop MapReduce wrote intermediate results to disk between every step. Spark keeps them in memory, which made iterative ML and interactive queries practical on clusters. Then ask what has changed since: a single laptop now has many cores and plenty of RAM, and engines such as Polars and DuckDB use them well.
- [ ] **Case study.** Use a synthetic table-size inventory for the Databricks workspace scan. Discuss memory, data growth and workload shape when deciding what to distribute. Compare the candidate solutions on the same input.
- [ ] **Benchmark a real operation.** [Notebook Section 7](../notebooks/01_historical_ingestion.ipynb) already compares pandas with PyArrow against lazy Polars on one size, about 2 million rows, and checks that the results match. Extend it to several sizes, and add a `POLARS_MAX_THREADS=1` run in a separate process to separate the effect of threads from the effect of the query plan. Note that pandas computes mostly on one thread, but its PyArrow Parquet reader can use several. Keep file reads separate from computation, warm up, repeat, and report median time and Polars' [thread pool size](https://docs.pola.rs/api/python/stable/reference/api/polars.thread_pool_size.html). Let the results decide which tool wins each case.
- [ ] **Machine learning on Spark (theory).** Spark ML builds models from **transformers** (turn one DataFrame into another, such as a fitted scaler) and **estimators** (fit on data and return a transformer, such as a model), chained into a **pipeline**. `CrossValidator` and `TrainValidationSplit` are Spark's versions of K-fold and a single split. `applyInPandas` runs ordinary pandas or scikit-learn code once per group in parallel. For example, train one model per ticker if this project had hundreds of tickers.
- [ ] **Spark vs Ray, and distributed tuning (theory).** Spark is built for data-parallel work over large tables. **Ray** is built for running many Python tasks in parallel, such as model training and tuning trials. **Ray Tune** runs hyperparameter trials across cores or machines and can use Optuna's search algorithm. Use it when one tuning job takes hours. Our 30 trials take minutes, which is why this project tunes on one machine.
- [ ] **Try the same operation in local PySpark.** Explain why startup and shuffle can cost more than the work itself on small inputs. Local Spark is still one machine. A real cluster or distributed model training is optional.

**Show at the end:** One timing table and a short recommendation for this project, supported by the measurements. Keep the ingestion and forecasting demos runnable on a laptop.

## Sprint 5 · Business dashboard with AI coding agents *(optional)*

A session facilitated with a co-instructor on building software with AI coding agents. The goal is a small **business analytics dashboard** over everything the pipeline produces, kept in this repository under `dashboard/`.

- [ ] **Write the brief before the code.** Who is the user, for example an analyst who asks "should I trust today's forecast?" Which five numbers do they need? Write a one-page spec and add a `dashboard/AGENTS.md` with conventions. Agents do better work from a clear brief, just as people do.
- [ ] **Read through a safe data layer.** Create SQL views in Supabase for the dashboard, for example latest forecast, forecast vs actual, and pipeline freshness. Query them **server-side** with the read-only role from [SECURITY.md exercise 1](SECURITY.md#6-where-this-goes-next). Never ship the service-role key or the database URI to the browser.
- [ ] **Build a simple Next.js app.** Suggested panels:
  - latest close, and the next six-hour forecast as a price and a return
  - forecast vs actual over recent checkpoints
  - rolling error of the model vs the zero-return baseline, and directional hit rate
  - pipeline health: time of the last ingested bar, last run state, rows per day, bars with rescued fields
- [ ] **Review like a teammate.** Ask the agent for small changes, read every diff, run the app, and keep CI green. A PR from an agent goes through the same `protect-main` ruleset as anyone else's.

**Show at the end:** A dashboard that answers one business question end to end, from the Yahoo bar through Silver, Gold, the model and the forecast, to a number on screen.
