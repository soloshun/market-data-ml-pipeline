# Instructor walkthrough · the ML lifecycle in code · 2 hours

The practical session after the three lifecycle lectures (problem framing to monitoring, cross-validation and tuning, deployment and drift). It builds on the hourly Prefect pipeline: same Silver table, same feature code, same release process. MLflow is next week, so this session tracks results by hand on purpose.

Teach from the [ML lifecycle notebook](../notebooks/02_ml_lifecycle.ipynb) on one side and the linked source files on the other. End by releasing the training and prediction flows live, through a pull request.

## Before class

1. `uv sync --locked --group notebook --group ml`, open the notebook with the `.venv` kernel, and **Run All** once. The first run downloads two years of hourly bars and saves a snapshot to `data/ml/snapshots/`. Later runs reuse it, so class doesn't depend on Yahoo. The whole notebook takes about two minutes.
2. Optional: copy the notebook, set `DATA_SOURCE = "synthetic"`, and run it too. That copy shows a model that *does* beat the baseline, which is the contrast for Section 13.
3. Have the release PR open in GitHub with **checks** green, and Supabase **SQL Editor** open with [`sql/schema.sql`](../sql/schema.sql) ready to paste. The steps are in [DEPLOYMENT.md §8](DEPLOYMENT.md#8-release-the-ml-flows).
4. Rehearse the flows locally if you have time: `uv run market-data hourly --source yfinance`, then `uv run market-data train --trials 5` and `uv run market-data forecast`.

## Run of show

| Time | Notebook section | Point to make | Links back to the lectures |
| --- | --- | --- | --- |
| 0:00–0:10 | 1. Frame the problem | The business question comes first. Success means beating "predict zero" on unseen checkpoints. We predict a **return**, not a price | Problem framing, success metrics, log returns |
| 0:10–0:20 | 2. Acquire, 3. Clean | The same fetch and Silver rules as the pipeline. Freeze a snapshot. Check duplicates and extreme moves (data poisoning) and gaps (closures) | Data acquisition and cleaning, duplicates after backfill |
| 0:20–0:35 | 4. EDA | Fat tails → MAE. Near-zero autocorrelation → expect a small edge. Box plots and volume by hour → volatility and time features | EDA methods: box plots, distributions, correlations |
| 0:35–0:50 | 5. Features | One example per checkpoint, read aloud. Cyclical time on a clock face. Pearson heatmap and redundancy. Training/serving skew | Feature engineering vs selection, sine and cosine time |
| 0:50–1:00 | 6. Split, 7. Baselines | Time-ordered split with a gap. Ridge loses to "predict zero" on real gold. Do the time features earn their place? | Start simple, the linear regression debate |
| 1:00–1:10 | 8. Validation | `TimeSeriesSplit` picture. The leakage demo: one centred average makes the score 64 % "better" | K-fold and why shuffling leaks the future |
| 1:10–1:25 | 9. Count the fits, 10. Optuna | Do the maths before running: 17 × 32 = 544 from class, 16 × 32 + 1 = 513 in `GridSearchCV`. Grid, random and Bayesian on the same budget. XGBoost vs LightGBM | Grid search cost, Bayesian optimization + K-fold as the standard |
| 1:25–1:35 | 11. Nested CV, 12. The model loop | Nested CV costs 3 × 31 = 93 fits for an honest estimate. Five models in one loop and a leaderboard. The run log is messy on purpose: that's next week's MLflow | Nested CV, inner and outer loops |
| 1:35–1:45 | 13. Test once, 14. Save | Selection rule written before looking. On real gold the winner doesn't beat zero. That's the method working | Validation, honest reporting |
| 1:45–1:58 | 15. Release live | Run the schema, merge the PR, watch **deploy**, run training and forecasting, query the registry, then make the gate reject | Deployment, batch serving, production gate, monitoring |
| 1:58–2:00 | Your turn | Labs 11 and 12 on their own Gold table | — |

## The live release, step by step

Follow [DEPLOYMENT.md §8](DEPLOYMENT.md#8-release-the-ml-flows). The points worth saying out loud:

- **Schema first, code second.** The additive SQL runs before the merge, so the first run has tables to write to.
- **"Before, there was no training or inference pipeline. Now there is."** Show **Deployments** before and after the deploy job: two new deployments, versioned by the commit SHA.
- **The registry is a hand-made MLflow.** One row per training run: parameters, metrics, status. Production keeps only the **hyperparameters** and the prediction flow retrains with them. Ask: what's good and bad about that? (Simple and always uses the newest data, but the model that predicts isn't byte-for-byte the one the gate scored, and it doesn't scale to slow models.)
- **The gate is lenient on purpose,** 3 % against the baseline and 1 % against the champion, so class sees a promotion. Then custom-run training with `baseline_tolerance = -0.05` and watch it reject. The champion keeps running.
- **Batch serving with backfill.** The first forecast run fills the last seven days, and the rerun writes nothing. Same watermark idea as ingestion catch-up.
- **Monitoring starts with late labels.** Forecasts are scored when the target bar arrives, and the logs compare live MAE with the baseline's.

## If something goes wrong

| Problem | Fallback |
| --- | --- |
| Yahoo is slow or rate-limited | The notebook reuses the saved snapshot. Or set `DATA_SOURCE = "synthetic"` |
| A cell takes too long | Lower `N_TRIALS` to 10 in the settings cell and rerun from Section 10 |
| The deploy job fails | Read its log. Most often it's a missing variable or secret ([DEPLOYMENT.md §4](DEPLOYMENT.md#4-connect-github-actions-to-prefect)). Show the flows locally with `market-data train` and `market-data forecast` instead |
| The training run crashes importing LightGBM | The flow skips a library that can't load and logs a warning. XGBoost still trains |
| The gate rejects the first candidate | Real data is noisy. Show the reason in `model_registry`, then custom-run with `baseline_tolerance = 0.05` |
