BEGIN;

CREATE TABLE IF NOT EXISTS market_prices (
    symbol TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    open REAL NOT NULL CHECK (open > 0 AND open < 1e999),
    high REAL NOT NULL CHECK (high > 0 AND high < 1e999),
    low REAL NOT NULL CHECK (low > 0 AND low < 1e999),
    close REAL NOT NULL CHECK (close > 0 AND close < 1e999),
    volume INTEGER NOT NULL CHECK (volume >= 0),
    source TEXT NOT NULL CHECK (source IN ('fixture', 'yfinance')),
    ingested_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (symbol, trade_date),
    CHECK (low <= min(open, close) AND high >= max(open, close)),
    CHECK ((source = 'fixture') = (symbol = 'XAUUSD-DEMO'))
);

CREATE TABLE IF NOT EXISTS market_features (
    symbol TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    daily_return REAL,
    sma_5 REAL,
    sma_20 REAL,
    volatility_5 REAL,
    computed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (symbol, trade_date),
    FOREIGN KEY (symbol, trade_date) REFERENCES market_prices (symbol, trade_date)
);

CREATE TABLE IF NOT EXISTS hourly_prices (
    symbol TEXT NOT NULL,
    bar_start_utc TEXT NOT NULL,
    open REAL NOT NULL CHECK (open > 0 AND open < 1e999),
    high REAL NOT NULL CHECK (high > 0 AND high < 1e999),
    low REAL NOT NULL CHECK (low > 0 AND low < 1e999),
    close REAL NOT NULL CHECK (close > 0 AND close < 1e999),
    volume INTEGER NOT NULL CHECK (volume >= 0),
    source TEXT NOT NULL CHECK (source IN ('fixture', 'yfinance')),
    _rescued_data TEXT,
    ingested_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (symbol, bar_start_utc),
    CHECK (low <= min(open, close) AND high >= max(open, close)),
    CHECK ((source = 'fixture') = (symbol = 'XAUUSD-DEMO'))
);

CREATE TABLE IF NOT EXISTS hourly_features (
    symbol TEXT NOT NULL,
    bar_start_utc TEXT NOT NULL,
    hourly_return REAL,
    sma_5 REAL,
    sma_20 REAL,
    volatility_5 REAL,
    computed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (symbol, bar_start_utc),
    FOREIGN KEY (symbol, bar_start_utc) REFERENCES hourly_prices (symbol, bar_start_utc)
);

CREATE TABLE IF NOT EXISTS model_registry (
    model_id INTEGER PRIMARY KEY AUTOINCREMENT,
    model_name TEXT NOT NULL,
    model_family TEXT NOT NULL CHECK (model_family IN ('ridge', 'random_forest', 'hist_gradient_boosting', 'xgboost', 'lightgbm')),
    trained_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    train_start_utc TEXT NOT NULL,
    train_end_utc TEXT NOT NULL,
    gate_start_utc TEXT NOT NULL,
    feature_columns TEXT NOT NULL,
    hyperparameters TEXT NOT NULL,
    metrics TEXT NOT NULL,
    library_version TEXT NOT NULL,
    code_revision TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('champion', 'rejected', 'retired')),
    decision TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS one_champion_per_model
    ON model_registry (model_name) WHERE status = 'champion';

CREATE TABLE IF NOT EXISTS hourly_forecasts (
    symbol TEXT NOT NULL,
    checkpoint_utc TEXT NOT NULL,
    model_id INTEGER NOT NULL,
    target_bar_start_utc TEXT NOT NULL,
    input_close REAL NOT NULL,
    predicted_return_pct REAL NOT NULL,
    predicted_close REAL NOT NULL,
    predicted_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    backfilled INTEGER NOT NULL,
    actual_close REAL,
    actual_return_pct REAL,
    scored_at TEXT,
    PRIMARY KEY (symbol, checkpoint_utc, model_id)
);

COMMIT;
