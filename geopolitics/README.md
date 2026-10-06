# 🌍 Geopolitics — Polymarket Read-Only Market-Discovery & Data-Collection System

> Part of [`poly_data_collector`](../README.md) (the `geopolitics/` domain). All commands below
> are run **from this folder** (`cd geopolitics`). The original build spec lives in
> [docs/build-prompt.md](docs/build-prompt.md).

An autonomous, **read-only** collector for Polymarket. Given a config of topics
(default: **geopolitics — US–Iran / Middle East / conflict & ceasefire markets**) it:

1. **Discovers** matching markets (active **and** resolved) via the Gamma API.
2. **Backfills** their history: price time-series (CLOB), executed trades (Data API), and
   volume derived from trades.
3. **Ingests real-time** data via the CLOB WebSocket (trades, order-book snapshots,
   best bid/ask, lifecycle events).
4. **Aligns timestamped news** (GDELT) to each market, so you can test *"did public news
   precede the price move?"*
5. **Stores** everything in a clean, queryable SQLite DB, plus **derived per-bucket metrics**
   (volume z-scores and a volume-vs-price **divergence** flag) that prep the downstream
   anomaly-detection work.

> ## ⚠️ Scope boundary — READ-ONLY
> This system **only discovers markets and collects/stores data**. It does **not** place
> orders, sign transactions, manage wallets/keys/funds, or call any authenticated/trading
> endpoint. Every endpoint used is public and unauthenticated. There is no downstream
> trading action — the divergence flag is computed and stored, nothing else.

The engineering decisions and the **live-verified API facts** are documented in
[DECISIONS.md](DECISIONS.md). Read it — Polymarket's real API differs from its docs in
several places (JSON-encoded array fields, a 3000-trade offset cap, resolved markets serving
no price history, etc.) and those quirks shaped this code.

---

## Quickstart (two commands)

```bash
# 1) Set up the environment (Python 3.11+)
python3 -m venv .venv && . .venv/bin/activate && pip install -e .

# 2) Run the whole system (discovery + backfill + stream + news + features)
cp config.example.yaml config.yaml      # already shipped; edit to taste
polymkt run
```

`polymkt run` does an initial discovery + backfill + news + features pass, then starts the
live WebSocket stream and keeps re-discovering / re-computing on a schedule. Stop it any time
with Ctrl-C — it shuts down gracefully and is safe to restart (idempotent + resumable).

Prefer to go step by step? See the CLI commands below. For a self-contained demonstration:

```bash
polymkt demo --limit 6
```

---

## CLI commands

All commands take `-c/--config <path>` (default `config.yaml`), `--db <path>` to override the
DB, and `--log-level`.

| Command | What it does |
|---|---|
| `polymkt discover` | Resolve topics → tags/search/slugs → enumerate matching events/markets (active **and** closed) → upsert market metadata (incl. resolution rules + both token ids). |
| `polymkt backfill [--limit N]` | For tracked markets (open-first, by volume): pull **price history** (windowed + stitched), recent **trades**, aggregate **volume buckets**, recompute **features**. Resumable. |
| `polymkt features` | Recompute volume buckets + z-score/divergence features from stored trades. |
| `polymkt news` | Fetch timestamped news (GDELT) per topic and align to markets. |
| `polymkt stream` | Subscribe to the WebSocket for all tracked tokens; persist trades, book snapshots, best bid/ask, lifecycle events. Ctrl-C to stop. |
| `polymkt status` | Row counts per table, last-update times, tracked-market summary, data-quality checks (price gaps, duplicate trades, divergence count). |
| `polymkt shocks [--discover]` | Find markets that moved suddenly on a news trigger (missile/strike/ceasefire-break), then record **±24h of 1‑min price history** around each trigger + in-window trades, and report the absorption dynamics. See "Shock capture" below. |
| `polymkt run` | Orchestrate everything continuously with graceful shutdown. |
| `polymkt demo [--limit N]` | End-to-end US–Iran demonstration with a printed report (price history, per-minute volume buckets, z-score/divergence features, aligned news). |

---

## Configuration (`config.yaml`)

The single source of truth. Highlights (full annotated file: `config.example.yaml`):

- **`topics`** — what to track. Each topic has `tags` (slugs, resolved to ids at runtime —
  never hardcoded), `search` (free-text `/public-search` seeds), `event_slugs`,
  `market_slugs`, `news_keywords`, and `include_closed`. Shipped seeded for US–Iran / Middle
  East.
- **`backfill`** — `start_date` (null = full history), `price_fidelity_minutes`,
  `bucket_seconds`, and `max_markets` (cap per run; `null` = all discovered markets).
- **`features`** — bucket sizes, `baseline_window`, `ewma_halflife`, `zscore_threshold`,
  `price_change_threshold` (what counts as "price didn't move").
- **`websocket`**, **`news`**, **`onchain`**, **`schedule`**, **`ratelimit`** — see comments
  in `config.example.yaml`.

No secrets are required (`.env.example` documents the optional knobs).

---

## Data model (SQLite, WAL mode)

All `*_ts` columns are **UTC epoch seconds**. Schema: `polymkt_collector/storage/schema.sql`.

| Table | Contents |
|---|---|
| `markets` | One row per market: `condition_id` (PK), slug, question, **description (resolution rules)**, outcomes, **`token_id_yes`/`token_id_no`**, end/start dates, neg_risk, closed/active, volume, liquidity, tags, matched topics. |
| `price_history` | `(token_id, ts)` → price (0..1). Per **outcome token**. |
| `trades` | Executed trades; dedup by `trade_uid` (sha1 of the natural tuple). `proxy_wallet` enables per-wallet flow analysis. |
| `book_snapshots` | Live order-book snapshots (reconstructed from WS `book` + `price_change`) and `best_bid_ask` quotes. **The only source of historical book depth.** |
| `lifecycle_events` | `new_market` / `market_resolved` / `tick_size_change` from the WS. |
| `news` | Timestamped articles aligned to markets; unique on `(market_condition_id, url)`. |
| `volume_buckets` | Per-token fixed buckets (60s & 300s): volume, notional, trade_count, buy/sell size, vwap. |
| `features` | Per-bucket `vol_zscore`, `vol_ewma`, `price_change`, and the **`divergence_flag`**. |
| `shock_events` | One row per detected sudden move: trigger time, direction, steepest-leg Δ, pre/post levels, move & absorption durations, and the captured ±window bounds. |
| `checkpoints` | `(module, key)` → cursor; powers resumable, idempotent backfill. |

### Derived metrics / the divergence flag
Per token and bucket size, `features` stores a rolling baseline (mean/std + EWMA) of bucket
volume, the current bucket's **volume z-score**, the bucket **price change**, and:

```
divergence_flag = (vol_zscore >= zscore_threshold) AND (|price_change| <= price_change_threshold)
```

i.e. **"high volume but the price hasn't moved yet"** — a candidate for informed flow ahead
of the public. It is only computed and stored; **no action is triggered.**

---

## Shock capture — price dynamics when a news trigger hits

War / ceasefire / strike markets are often *decided by a single event* — price gaps from one
regime to another within minutes/hours. `polymkt shocks` records the price dynamics around
those moves so you can study how the market absorbs the triggering news:

```bash
polymkt shocks            # uses already-discovered markets
polymkt shocks --discover # run discovery first (picks up new conflict markets)
```

For each detected shock it:
1. Scans trigger-type markets (`shocks.slug_keywords`) for the steepest price move (a coarse
   hourly pass locates the trigger).
2. Backfills **±`window_hours` (default 24h) of 1‑minute price history** around the trigger —
   48h at 1‑min is one CLOB call, well under the response cap.
3. Pulls in-window trades (Data API, best-effort within its ~3000 cap) and computes
   volume buckets + features for the window.
4. Measures the **steepest-leg Δ**, the pre-trigger **baseline**, the **settled** level, the
   move duration, and the **absorption time** (how long until price settles within
   `settle_tolerance` and stays there).
5. Stores it in `shock_events` and prints an hourly trajectory around the trigger.

**Reality note:** *resolved* markets almost never serve CLOB price history, but a market whose
outcome was *just* decided by a shock is typically still open (or very recently closed) and
**does** serve full history — exactly the cases this targets. Tune `shocks.min_move`,
`window_hours`, and `slug_keywords` in `config.yaml`.

Query a captured shock's minute-by-minute window:
```sql
SELECT * FROM shock_events ORDER BY trigger_ts DESC;        -- the catalogue
-- 1-min YES price from 24h before to 24h after a trigger:
SELECT ts, price FROM price_history
WHERE token_id = (SELECT token_id FROM shock_events WHERE slug LIKE '%ceasefire-continue-through-may-25%')
  AND ts BETWEEN (SELECT window_start_ts FROM shock_events WHERE slug LIKE '%may-25%')
             AND (SELECT window_end_ts   FROM shock_events WHERE slug LIKE '%may-25%')
ORDER BY ts;
```

Example captured (June 2026 run): *Israel announces Lebanon ceasefire extension* — flat ~0.19
for 24h, then a clean climb to 0.999 over ~5h after the trigger; *Iran ceasefire continue
through May 25* — held at ~0.99 then collapsed to ~0.00 when the ceasefire broke (Δ≈−0.99).

---

## Querying the DB

```bash
sqlite3 data/polymarket.db
```
```sql
-- Tracked markets by volume
SELECT slug, closed, volume FROM markets ORDER BY volume DESC LIMIT 10;

-- Price history for a token
SELECT ts, price FROM price_history WHERE token_id = '<token>' ORDER BY ts;

-- Biggest volume-z-score / divergence moments for a token
SELECT bucket_start_ts, vol_zscore, price_change, divergence_flag
FROM features WHERE token_id = '<token>' AND bucket_seconds = 60
ORDER BY vol_zscore DESC LIMIT 20;

-- News around a market (join on the market's condition_id)
SELECT published_ts, domain, title FROM news
WHERE market_condition_id = '<condition_id>' ORDER BY published_ts;
```

Pandas/DuckDB work directly against the file too (`pip install -e ".[parquet]"`).

---

## Known limitations & the optional on-chain deep backfill

- **Trades depth:** the Data API `/trades` endpoint is **offset-only, has no time filter, and
  rejects offsets past 3000** (`"max historical activity offset of 3000 exceeded"`). So REST
  backfill reaches only roughly the **most recent ~3000–3500 trades per market**. Going
  forward this stops mattering because new trades are captured live via the WebSocket.
- **Resolved markets** frequently serve **no price history** from CLOB (and 400 on windowed
  queries) — handled gracefully as "no data." This is why `backfill` prioritizes **open**
  markets, which do have full price series.
- **Order-book depth has no REST history** — the only way to retain it is to capture WS `book`
  snapshots live, which the streamer does (throttled).

### Enabling the on-chain deep backfill (past the 3000-trade cap)
All trades settle on Polygon. For the *complete* historical ledger, plug an on-chain source
behind the existing interface (`polymkt_collector/clients/onchain.py`):

1. Set `onchain.enabled: true` and an `endpoint` in `config.yaml`.
2. Implement `GoldskyClickHouseSource.iter_trades(...)` (a SQL query against Goldsky /
   CryptoHouse ClickHouse at `crypto.clickhouse.com`, or swap in **Dune** / **Allium**). It
   yields the same `Trade` objects, so storage, volume buckets, and features work unchanged.

The core build runs fully without it.

---

## Project layout

```
polymkt_collector/
  config.py            # pydantic config + YAML/.env loader
  ratelimit.py         # per-endpoint async token-bucket (encodes official budgets)
  util.py              # UTC timestamp normalization, JSON-string field parsing
  logging_setup.py     # structlog: console + rotating JSON file
  clients/
    base.py            # async httpx client: rate limit + retry/backoff
    gamma.py clob.py data.py   # REST: discovery / prices / trades
    ws.py              # WebSocket parser + auto-reconnecting connection manager
    news.py            # pluggable NewsSource (GDELT default)
    onchain.py         # optional on-chain deep-backfill interface (stub)
  storage/
    db.py models.py schema.sql # SQLite data layer + pydantic models
  discovery.py backfill.py realtime.py features.py news.py
  app.py cli.py        # wiring + CLI/orchestration
config.example.yaml  config.yaml  .env.example  DECISIONS.md  tests/
```

## Tests

```bash
pip install -e ".[dev]"
pytest -q
```

Covers trade→volume-bucket aggregation, the z-score / divergence math, timestamp
normalization (seconds vs milliseconds), idempotent upserts, WebSocket message parsing
(recorded payloads), book reconstruction, and price-window stitching.
