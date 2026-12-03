BEGIN;

-- A dedicated schema keeps these tables outside Supabase's default public Data API.
CREATE SCHEMA IF NOT EXISTS market_data;

CREATE TABLE IF NOT EXISTS market_data.market_prices (
    symbol text NOT NULL,
    trade_date date NOT NULL,
    open double precision NOT NULL CHECK (open > 0 AND open < 'Infinity'::double precision),
    high double precision NOT NULL CHECK (high > 0 AND high < 'Infinity'::double precision),
    low double precision NOT NULL CHECK (low > 0 AND low < 'Infinity'::double precision),
    close double precision NOT NULL CHECK (close > 0 AND close < 'Infinity'::double precision),
    volume bigint NOT NULL CHECK (volume >= 0),
    source text NOT NULL CHECK (source IN ('fixture', 'yfinance')),
    ingested_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, trade_date),
    CHECK (low <= least(open, close) AND high >= greatest(open, close)),
    CHECK ((source = 'fixture') = (symbol = 'XAUUSD-DEMO'))
);

CREATE TABLE IF NOT EXISTS market_data.market_features (
    symbol text NOT NULL,
    trade_date date NOT NULL,
    daily_return double precision,
    sma_5 double precision,
    sma_20 double precision,
    volatility_5 double precision,
    computed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, trade_date),
    FOREIGN KEY (symbol, trade_date)
        REFERENCES market_data.market_prices (symbol, trade_date)
);

CREATE TABLE IF NOT EXISTS market_data.hourly_prices (
    symbol text NOT NULL,
    bar_start_utc timestamptz NOT NULL,
    open double precision NOT NULL CHECK (open > 0 AND open < 'Infinity'::double precision),
    high double precision NOT NULL CHECK (high > 0 AND high < 'Infinity'::double precision),
    low double precision NOT NULL CHECK (low > 0 AND low < 'Infinity'::double precision),
    close double precision NOT NULL CHECK (close > 0 AND close < 'Infinity'::double precision),
    volume bigint NOT NULL CHECK (volume >= 0),
    source text NOT NULL CHECK (source IN ('fixture', 'yfinance')),
    ingested_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, bar_start_utc),
    CHECK (low <= least(open, close) AND high >= greatest(open, close)),
    CHECK ((source = 'fixture') = (symbol = 'XAUUSD-DEMO'))
);

-- Upgrade existing hourly Silver tables as well as fresh installations.
ALTER TABLE market_data.hourly_prices ADD COLUMN IF NOT EXISTS _rescued_data jsonb;

CREATE TABLE IF NOT EXISTS market_data.hourly_features (
    symbol text NOT NULL,
    bar_start_utc timestamptz NOT NULL,
    hourly_return double precision,
    sma_5 double precision,
    sma_20 double precision,
    volatility_5 double precision,
    computed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, bar_start_utc),
    FOREIGN KEY (symbol, bar_start_utc)
        REFERENCES market_data.hourly_prices (symbol, bar_start_utc)
);

-- Machine learning. One row per training run: the winning hyperparameters and the gate's verdict.
-- A small stand-in for an MLflow tracking server and model registry.
CREATE TABLE IF NOT EXISTS market_data.model_registry (
    model_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    model_name text NOT NULL,
    model_family text NOT NULL CHECK (model_family IN ('ridge', 'random_forest', 'hist_gradient_boosting', 'xgboost', 'lightgbm')),
    trained_at timestamptz NOT NULL DEFAULT now(),
    train_start_utc timestamptz NOT NULL,
    train_end_utc timestamptz NOT NULL,
    gate_start_utc timestamptz NOT NULL,
    feature_columns jsonb NOT NULL,
    hyperparameters jsonb NOT NULL,
    metrics jsonb NOT NULL,
    library_version text NOT NULL,
    code_revision text NOT NULL,
    status text NOT NULL CHECK (status IN ('champion', 'rejected', 'retired')),
    decision text NOT NULL
);

-- The database itself guarantees there is never more than one champion.
CREATE UNIQUE INDEX IF NOT EXISTS one_champion_per_model
    ON market_data.model_registry (model_name) WHERE status = 'champion';

-- One row per checkpoint and model. model_id 0 is the zero-return baseline.
CREATE TABLE IF NOT EXISTS market_data.hourly_forecasts (
    symbol text NOT NULL,
    checkpoint_utc timestamptz NOT NULL,
    model_id bigint NOT NULL,
    target_bar_start_utc timestamptz NOT NULL,
    input_close double precision NOT NULL,
    predicted_return_pct double precision NOT NULL,
    predicted_close double precision NOT NULL,
    predicted_at timestamptz NOT NULL DEFAULT now(),
    backfilled boolean NOT NULL,
    actual_close double precision,
    actual_return_pct double precision,
    scored_at timestamptz,
    PRIMARY KEY (symbol, checkpoint_utc, model_id)
);

COMMIT;
