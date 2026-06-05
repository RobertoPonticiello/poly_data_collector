-- Polymarket collector schema (SQLite). All *_ts columns are UTC epoch SECONDS.
-- Idempotent: safe to run repeatedly (CREATE TABLE IF NOT EXISTS).

CREATE TABLE IF NOT EXISTS markets (
    condition_id      TEXT PRIMARY KEY,
    market_id         TEXT,
    slug              TEXT,
    question          TEXT,
    description       TEXT,            -- resolution rules, stored verbatim
    outcomes          TEXT,            -- JSON array
    token_id_yes      TEXT,
    token_id_no       TEXT,
    end_date          INTEGER,         -- UTC seconds
    start_date        INTEGER,
    neg_risk          INTEGER,
    closed            INTEGER,
    active            INTEGER,
    enable_order_book INTEGER,
    volume            REAL,
    liquidity         REAL,
    event_slug        TEXT,
    tags              TEXT,            -- JSON array of tag slugs
    topics            TEXT,            -- JSON array of matched topic names
    first_seen_ts     INTEGER,
    last_updated_ts   INTEGER
);
CREATE INDEX IF NOT EXISTS idx_markets_closed ON markets(closed);
CREATE INDEX IF NOT EXISTS idx_markets_token_yes ON markets(token_id_yes);
CREATE INDEX IF NOT EXISTS idx_markets_token_no ON markets(token_id_no);

CREATE TABLE IF NOT EXISTS price_history (
    token_id  TEXT NOT NULL,
    ts        INTEGER NOT NULL,        -- UTC seconds
    price     REAL NOT NULL,
    PRIMARY KEY (token_id, ts)
);

CREATE TABLE IF NOT EXISTS trades (
    trade_uid        TEXT PRIMARY KEY,  -- sha1 of natural tuple (see DECISIONS.md)
    transaction_hash TEXT,
    condition_id     TEXT,
    token_id         TEXT,
    outcome          TEXT,
    outcome_index    INTEGER,
    side             TEXT,              -- BUY/SELL (taker perspective)
    size             REAL,
    price            REAL,
    proxy_wallet     TEXT,
    ts               INTEGER,           -- UTC seconds
    source           TEXT               -- 'data_api' / 'ws' / 'onchain'
);
CREATE INDEX IF NOT EXISTS idx_trades_cond_ts ON trades(condition_id, ts);
CREATE INDEX IF NOT EXISTS idx_trades_token_ts ON trades(token_id, ts);

CREATE TABLE IF NOT EXISTS book_snapshots (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    token_id  TEXT NOT NULL,
    ts        INTEGER NOT NULL,
    bids      TEXT,                     -- JSON [{price,size}]
    asks      TEXT,
    best_bid  REAL,
    best_ask  REAL,
    spread    REAL,
    hash      TEXT,
    source    TEXT                      -- 'ws_book' / 'ws_bba'
);
CREATE INDEX IF NOT EXISTS idx_book_token_ts ON book_snapshots(token_id, ts);

CREATE TABLE IF NOT EXISTS lifecycle_events (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    condition_id TEXT,
    token_id     TEXT,
    event_type   TEXT,                  -- new_market/market_resolved/tick_size_change
    payload      TEXT,                  -- JSON
    ts           INTEGER
);
CREATE INDEX IF NOT EXISTS idx_lifecycle_ts ON lifecycle_events(ts);

CREATE TABLE IF NOT EXISTS news (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    market_condition_id TEXT,
    title               TEXT,
    url                 TEXT,
    domain              TEXT,
    published_ts        INTEGER,        -- UTC seconds
    source              TEXT,
    query_used          TEXT,
    language            TEXT,
    UNIQUE (market_condition_id, url)
);
CREATE INDEX IF NOT EXISTS idx_news_cond_ts ON news(market_condition_id, published_ts);

CREATE TABLE IF NOT EXISTS volume_buckets (
    token_id        TEXT NOT NULL,
    bucket_start_ts INTEGER NOT NULL,
    bucket_seconds  INTEGER NOT NULL,
    volume          REAL,
    notional        REAL,
    trade_count     INTEGER,
    buy_size        REAL,
    sell_size       REAL,
    vwap            REAL,
    PRIMARY KEY (token_id, bucket_seconds, bucket_start_ts)
);

CREATE TABLE IF NOT EXISTS features (
    token_id          TEXT NOT NULL,
    bucket_start_ts   INTEGER NOT NULL,
    bucket_seconds    INTEGER NOT NULL,
    volume            REAL,
    vol_mean          REAL,
    vol_std           REAL,
    vol_zscore        REAL,
    vol_ewma          REAL,
    price_open        REAL,
    price_close       REAL,
    price_change      REAL,
    abs_price_change  REAL,
    divergence_flag   INTEGER,
    PRIMARY KEY (token_id, bucket_seconds, bucket_start_ts)
);
CREATE INDEX IF NOT EXISTS idx_features_div ON features(divergence_flag);

-- Sudden, news-triggered moves and the captured ±window around each (see shocks.py).
CREATE TABLE IF NOT EXISTS shock_events (
    token_id        TEXT NOT NULL,
    condition_id    TEXT,
    slug            TEXT,
    question        TEXT,
    trigger_ts      INTEGER,          -- refined moment the steep move began (UTC s)
    direction       TEXT,             -- 'up' / 'down'
    p_move_start    REAL,             -- price at the START of the steep move leg
    p_move_end      REAL,             -- price at the END of the steep move leg
    p_before        REAL,             -- pre-trigger baseline (median) price
    p_after         REAL,             -- settled (median) price after absorption
    d_price         REAL,             -- signed p_move_end - p_move_start (the move magnitude)
    t_majority_seconds INTEGER,       -- time to complete ~80% of the move
    move_seconds    INTEGER,          -- time from move start to first reaching settled level
    absorb_seconds  INTEGER,          -- time from move start until price settled within tol
    window_start_ts INTEGER,
    window_end_ts   INTEGER,
    fidelity_minutes INTEGER,
    n_price_points  INTEGER,
    n_trades        INTEGER,
    closed          INTEGER,
    captured_ts     INTEGER,
    PRIMARY KEY (token_id, trigger_ts)
);
CREATE INDEX IF NOT EXISTS idx_shock_trigger ON shock_events(trigger_ts);

CREATE TABLE IF NOT EXISTS checkpoints (
    module     TEXT NOT NULL,
    key        TEXT NOT NULL,
    cursor     TEXT,
    updated_ts INTEGER,
    PRIMARY KEY (module, key)
);
