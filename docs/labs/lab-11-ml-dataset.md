# Lab 11 · From your Gold table to a model-ready dataset

**Time:** 75 minutes · **You will:** frame a prediction question for your own data, turn your stored tables into one example per row with a target that lies in the future, explore it, split it by time, and find the baseline every model has to beat.

[All labs](README.md) · Previous: [Lab 10](lab-10-harden.md) · Next: [Lab 12](lab-12-tune-and-select.md)

## Why it matters

Your pipeline now fills a trusted table on a schedule. A model is the next consumer of that table, and most ML failures happen *before* any model is trained:

1. **The question is vague.** "Predict the weather" can't be scored. "Predict tomorrow's maximum temperature in Accra, and beat *tomorrow = today*" can.
2. **The target leaks.** A feature that quietly uses tomorrow's data makes a useless model look brilliant.
3. **The split shuffles time.** Testing on days that sit *between* training days answers a question nobody asks.
4. **There is no baseline.** An error of 0.65 °C means nothing until you know that guessing "same as today" scores 0.72 °C.

This lab is the [ML lifecycle notebook](../../notebooks/02_ml_lifecycle.ipynb), Sections 1–7, on your data instead of gold prices.

---

## Worked example

### 0. Install the ML tools and get enough history

```sh
uv add --group ml scikit-learn optuna
```

A dependency **group** keeps the ML libraries out of your pipeline's deployment, which doesn't need them. Run anything that uses them with `uv run --group ml …`.

Models need history. Backfill about two years with your Lab 8 flow, one year at a time:

```sh
uv run my-pipeline --start 2024-11-01 --end 2025-10-31
uv run my-pipeline --start 2025-11-01 --end 2026-11-30
```

### 1. Frame the problem

Write this down before any code. It's the contract for the rest of the lab:

| Question | Weather answer |
| --- | --- |
| What do we predict? | Tomorrow's `temp_max_c` for one location |
| When do we predict it? | Once a day, after today's row is loaded |
| What may a prediction use? | Today's row and earlier rows. Nothing from tomorrow |
| How do we score it? | Mean absolute error (MAE) in °C on days the model never saw |
| What must it beat? | *Tomorrow = today*, the simplest honest guess |

### 2. Build the examples

Create `src/my_pipeline/dataset.py`:

```python
"""Turn the stored weather tables into a model-ready dataset: one row per day, target tomorrow."""

import math
import sqlite3
from contextlib import closing

import polars as pl

FEATURES = [
    "temp_max_c",
    "temp_min_c",
    "precipitation_mm",
    "temp_range_c",
    "temp_max_7d_avg_c",
    "temp_max_change_c",
    "day_of_year_sin",
    "day_of_year_cos",
]
TARGET = "temp_max_tomorrow_c"


def read_history(database: str, location: str) -> pl.DataFrame:
    """Read Silver joined to Gold for one location, oldest first."""
    query = """
        SELECT d.location, d.observed_on, d.temp_max_c, d.temp_min_c, d.precipitation_mm,
               f.temp_range_c, f.temp_max_7d_avg_c
        FROM weather_daily AS d
        JOIN weather_features AS f USING (location, observed_on)
        WHERE d.location = ?
        ORDER BY d.observed_on
    """
    with closing(sqlite3.connect(database)) as connection:
        rows = connection.execute(query, (location,)).fetchall()
    columns = [
        "location",
        "observed_on",
        "temp_max_c",
        "temp_min_c",
        "precipitation_mm",
        "temp_range_c",
        "temp_max_7d_avg_c",
    ]
    return pl.DataFrame(rows, schema=columns, orient="row").with_columns(
        pl.col("observed_on").cast(pl.String).str.to_date()
    )


def build_examples(history: pl.DataFrame) -> pl.DataFrame:
    """Add model features and tomorrow's target. Every feature uses today or earlier only."""
    day = pl.col("observed_on").dt.ordinal_day()
    return (
        history.sort("location", "observed_on")
        .with_columns(
            pl.col("temp_max_c").diff().over("location").alias("temp_max_change_c"),
            (2 * math.pi * day / 365.25).sin().alias("day_of_year_sin"),
            (2 * math.pi * day / 365.25).cos().alias("day_of_year_cos"),
            # The target is the *next* row's value, but only if it really is the next day.
            pl.when(
                pl.col("observed_on").shift(-1).over("location")
                == pl.col("observed_on") + pl.duration(days=1)
            )
            .then(pl.col("temp_max_c").shift(-1).over("location"))
            .alias(TARGET),
        )
        .drop_nulls([*FEATURES, TARGET])
    )


def split_by_date(examples: pl.DataFrame, test_fraction: float = 0.2):
    """Train on the past, test on the most recent days. Never shuffle time series."""
    dates = examples["observed_on"].unique().sort()
    test_start = dates[int(len(dates) * (1 - test_fraction))]
    # The last training row's target is test_start's temperature, so leave a one-day gap.
    train = examples.filter(pl.col("observed_on") < test_start - pl.duration(days=1))
    test = examples.filter(pl.col("observed_on") >= test_start)
    return train, test
```

The important parts:

- **One row = one prediction you would really make.** Each row holds what was known at the end of a day, plus the answer that arrived the next day.
- **`shift(-1)` looks one row ahead, and only the target may do that.** The `when … then` refuses to call a row "tomorrow" if a day is missing in between. Gaps happen, and Lab 8 is how you fill them.
- **Cyclical time.** Day 365 and day 1 are neighbours, but the numbers 365 and 1 are far apart. Sine and cosine put the days of the year on a circle, so 31 December sits right next to 1 January. The workshop does the same for the hour of day and the day of the week.
- **`drop_nulls` removes the first week**, where the 7-day average doesn't exist yet, and the last day, whose tomorrow hasn't happened.
- **The one-day gap in the split.** The last training row's target is the first test day's temperature. Without the gap, the model would have seen part of the test set. This is the *purge gap* from the lecture.

> [!NOTE]
> On Supabase, use the same query through the connection you wrote in [Lab 9](lab-09-production.md). Only the placeholder changes, from `?` to `%s`.

### 3. Test that nothing looks ahead

Create `tests/test_dataset.py`:

```python
from datetime import date, timedelta

import polars as pl

from my_pipeline.dataset import TARGET, build_examples, split_by_date


def make_history(days=10, skip=None):
    start = date(2025, 1, 1)
    dates = [start + timedelta(days=i) for i in range(days) if i != skip]
    return pl.DataFrame(
        {
            "location": "accra",
            "observed_on": dates,
            "temp_max_c": [30.0 + i for i in range(len(dates))],
            "temp_min_c": 24.0,
            "precipitation_mm": 0.0,
            "temp_range_c": 6.0,
            "temp_max_7d_avg_c": 31.0,
        }
    )


def test_the_target_is_tomorrows_temperature():
    examples = build_examples(make_history())
    assert (examples[TARGET] == examples["temp_max_c"] + 1).all()
    assert examples["observed_on"].max() == date(2025, 1, 9)  # the last day has no tomorrow yet


def test_a_missing_day_never_becomes_a_target():
    examples = build_examples(make_history(skip=5))
    assert date(2025, 1, 5) not in examples["observed_on"].to_list()  # its "tomorrow" is missing


def test_training_ends_before_the_test_target_starts():
    train, test = split_by_date(build_examples(make_history(days=60)))
    assert train["observed_on"].max() + timedelta(days=1) < test["observed_on"].min()
```

```sh
uv run --group ml pytest tests/test_dataset.py
```

### 4. Explore, split and score the baselines

Create `scripts/lab11.py`. A notebook works just as well if you prefer one:

```python
import polars as pl
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error

from my_pipeline.dataset import FEATURES, TARGET, build_examples, read_history, split_by_date

history = read_history("data/pipeline.sqlite3", "accra")
print(history.describe())
examples = build_examples(history)
print(
    examples.select(pl.corr(f, TARGET).alias(f) for f in FEATURES)
    .transpose(include_header=True, column_names=["pearson_r"])
    .sort("pearson_r", descending=True)
)
train, test = split_by_date(examples)
print(
    f"{train.height} training days up to {train['observed_on'].max()}, "
    f"{test.height} test days from {test['observed_on'].min()}"
)

y = test[TARGET]
baselines = {
    "tomorrow = today": test["temp_max_c"],
    "tomorrow = training mean": pl.Series([train[TARGET].mean()] * test.height),
    "tomorrow = 7-day average": test["temp_max_7d_avg_c"],
}
for name, guess in baselines.items():
    print(f"{name:28} MAE {mean_absolute_error(y, guess):.3f} °C")

model = LinearRegression().fit(train.select(FEATURES), train[TARGET])
linear = mean_absolute_error(y, model.predict(test.select(FEATURES)))
print(f"{'linear regression':28} MAE {linear:.3f} °C")
```

```sh
uv run --group ml python scripts/lab11.py
```

You should see something like this. Your numbers depend on your dates and location:

```text
┌───────────────────┬───────────┐
│ column            ┆ pearson_r │
╞═══════════════════╪═══════════╡
│ temp_max_c        ┆ 0.86531   │
│ temp_min_c        ┆ 0.803472  │
│ temp_max_7d_avg_c ┆ 0.790731  │
│ day_of_year_sin   ┆ 0.666354  │
│ …                 ┆ …         │
│ precipitation_mm  ┆ 0.012696  │
│ temp_range_c      ┆ -0.053493 │
└───────────────────┴───────────┘
601 training days up to 2026-06-30, 151 test days from 2026-07-02
tomorrow = today             MAE 0.716 °C
tomorrow = training mean     MAE 1.651 °C
tomorrow = 7-day average     MAE 0.883 °C
linear regression            MAE 0.652 °C
```

How to read it:

- **`describe()` is your first data check.** Look at the min and max of every column. A 60 °C day or a negative rainfall is a pipeline bug, and it would poison the model.
- **Pearson correlation** measures how well a straight line links each feature to the target. Today's temperature is the strongest, which is why *tomorrow = today* is hard to beat. Features that correlate strongly *with each other*, like `temp_max_c` and the 7-day average, carry overlapping information. Pearson misses curved relationships, so a near-zero value doesn't prove a feature is useless.
- **Always score more than one baseline.** The training mean is easy to beat. *Tomorrow = today* is the honest one.
- **Linear regression is the first real model.** It beats persistence by about 9 % here. If it couldn't, a fancier model would need a very good reason to exist.

## Your turn

> [!TIP]
> **Using AI?** Copy-and-fill prompts for this lab are in [AI prompts](ai-prompts.md#lab-11--from-gold-to-a-model-ready-dataset). You still need to be able to explain every line you commit.

For **your** source:

1. **Frame it.** Fill in the five-row table from step 1 in your README: target, when you predict, what a prediction may use, the metric, and the baseline. If your data has no natural "next value", predict a change or a flag instead, such as tomorrow's change in price or whether tomorrow is a rainy day.
2. **Backfill** enough history for at least a few hundred examples.
3. **Write `dataset.py`** with `read_history`, `build_examples` and `split_by_date`. Add one cyclical time feature if your data has a cycle: day of year, day of week or hour of day.
4. **Test it.** At least: the target is the next value, a gap never becomes a target, and the split leaves a gap.
5. **Explore.** Run `describe()`, the Pearson table, and one chart of the target over time. Write three sentences in your README about what you saw.
6. **Score at least two baselines and a linear regression** on the test period. Record the numbers in your README.

Commit:

```sh
git add .
git commit -m "feat(ml): build the dataset and score baselines"
git push
```

## Checkpoint

- [ ] Your README states the prediction question, the metric and the baseline
- [ ] `build_examples` has tests showing the target is in the future and features are not
- [ ] The split is by time, with a gap, and never shuffled
- [ ] You know your baseline's MAE and whether linear regression beats it

## How the workshop repo does it

- [`ml/dataset.py`](../../src/market_data/ml/dataset.py) builds one example per six-hour checkpoint from the hourly bars. The input bar starts at *checkpoint − 1 h* and the target bar closes at *checkpoint + 6 h*.
- [`ml/features.py`](../../src/market_data/ml/features.py) reuses the pipeline's Gold features, then adds lags, momentum, volume and the sin/cos time features. One function serves training and prediction, so the two can't drift apart.
- [`ml/evaluate.py`](../../src/market_data/ml/evaluate.py) has the time split with its purge gap and the scoring.
- The [ML lifecycle notebook](../../notebooks/02_ml_lifecycle.ipynb), Sections 1–7, walks through all of it on gold prices, including box plots, a Pearson heatmap and a leakage demo.

## Stuck?

| Symptom | Fix |
| --- | --- |
| `ModuleNotFoundError: No module named 'sklearn'` | Run with the group: `uv run --group ml …` |
| `ModuleNotFoundError: No module named 'my_pipeline'` | Run from the project folder with `uv run`, so your package is installed |
| `no such table: weather_features` | Point `read_history` at the database your pipeline writes, `data/pipeline.sqlite3` |
| Only a handful of examples | Backfill more history (step 0). Each missing day also removes the day before it |
| A model scores far better than every baseline | Suspect leakage first. Check that no feature uses `shift(-1)` or a centred window |
| The test period is all one season | Use more history, or a smaller `test_fraction`, and say so in your README |

More fixes: [lab troubleshooting](troubleshooting.md).

## Go further

- Plot the test-period predictions next to the actual values. Where does the model miss most?
- Try `pl.corr(..., method="spearman")`. Spearman catches relationships that rise without being straight lines.
- Remove the two time features and score linear regression again. Do they earn their place?
