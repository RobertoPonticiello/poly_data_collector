# DECISIONS.md — Polymarket Read-Only Data Collector

This document records the engineering decisions and, crucially, the **API facts verified
against the live Polymarket API** on 2026-06-04. Everything here was confirmed by making
real probe calls and inspecting the returned JSON, not just reading docs.

> **Scope boundary (hard):** READ-ONLY. This system discovers markets and collects/stores
> data. It never places orders, signs transactions, touches private keys, or calls any
> authenticated/trading endpoint. Only public, unauthenticated read endpoints are used.

---

## 1. Verified API facts (probed live)

### Hosts
- Gamma (discovery):  `https://gamma-api.polymarket.com`
- CLOB (price history, books): `https://clob.polymarket.com`
- Data API (trades, holders, activity): `https://data-api.polymarket.com`
- WebSocket market channel: `wss://ws-subscriptions-clob.polymarket.com/ws/market`
- News (default): GDELT DOC 2.0 `https://api.gdeltproject.org/api/v2/doc/doc`

### User-Agent matters (verified)
- A request with UA `Python-urllib/3.12` → **HTTP 403** (Cloudflare blocks it).
- UA `python-httpx/0.27` → **HTTP 200**, and a browser-like UA → **HTTP 200**.
- Decision: the HTTP client always sends an explicit, browser-ish `User-Agent`
  (`polymkt-collector/<ver>`), never the stdlib urllib default.

### Gamma `/public-search?q=...` (verified)
- Returns `{"events": [...], "pagination": {...}}`. Each event embeds its `markets`.
- Use `limit_per_type` to cap result groups.

### Gamma `/tags` (verified)
- Returns a **flat JSON array** of `{id,label,slug,createdAt,updatedAt,requiresTranslation}`.
- **Capped at 100 per page** even if `limit=500` is requested → must paginate with `offset`.
- Tag IDs are strings. `geopolitics` = `100265`, `iran` = `78`, `trump` = `126`,
  `ceasefire` = `334`, `world` exists, etc. **We resolve by slug/label at runtime; we never
  hardcode numeric IDs in code** (the default config lists slugs, not IDs).

### Gamma `/events` and `/markets` (verified)
- Both return a **flat JSON array** (not wrapped in `{data:...}`).
- `/events?tag_id={id}&closed={true|false}&active={true|false}&limit=&offset=&order=&ascending=`
  works. Each event contains a `markets` array → enumerating events is the cheapest way to
  get markets. Geopolitics has huge events, e.g. `us-strikes-iran-by` (65 markets, ~$529M vol).
- `/markets?closed=false&active=true&enableOrderBook=true&order=volume24hr&...` works for
  enumerating individual open markets.
- Ordering values that work: `volume`, `volume24hr`, `liquidity`, `start_date`, `end_date`,
  `competitive`, `closed_time`. `ascending` defaults to `false`.

### Market object shape (verified, important quirks)
Fields present on a market object include: `id`, `question`, `conditionId`, `slug`,
`description` (the resolution rules — stored verbatim), `endDate`, `startDate`, `outcomes`,
`outcomePrices`, `clobTokenIds`, `volume`, `volumeNum`, `liquidity`, `active`, `closed`,
`closedTime`, `negRisk`, `enableOrderBook`, `lastTradePrice`, `bestAsk`, `spread`,
`orderPriceMinTickSize`, `umaResolutionStatus`, `resolvedBy`, etc.

**CRITICAL QUIRK:** `clobTokenIds`, `outcomes`, and `outcomePrices` are returned as
**JSON-encoded strings**, not native arrays. Example:
`"clobTokenIds": "[\"10355...\", \"11299...\"]"`. They must be `json.loads()`-parsed.
`clobTokenIds` holds **two** big-integer token-ID strings: index 0 = first outcome
("Yes"), index 1 = second ("No"), matching the `outcomes` order.

- `conditionId` is `0x` + 64 hex chars.
- A market may be `closed=True` while its parent event is `active=True` (neg-risk events
  whose individual sub-markets have resolved). Track at the **market** level.

### CLOB `/prices-history` (verified — the tricky one)
- Param `market` = **TOKEN/ASSET ID** (one of `clobTokenIds`), i.e. per-outcome, NOT conditionId.
- Params: `market` (req), `startTs`, `endTs` (unix **seconds**), `interval`
  ∈ {max, all, 1m, 1w, 1d, 6h, 1h}, `fidelity` (minutes, default 1).
- Response: `{"history": [{"t": <unix seconds>, "p": <float 0..1>}, ...]}`.
  `t` is uint32 → **seconds** (confirmed: values ~1.78e9 = 2026).
- **~10,000-point cap per response** (a 7-day window at default 1-min fidelity returned
  exactly 10002 points → that is the cap). Decision: window long ranges so each window
  yields < ~9,000 points: `window_seconds = fidelity_min * 60 * 9000`. Stitch & dedup on `t`.
- `interval=max` returns the full life of the token (e.g. 4448 pts at 1-min fidelity, or
  743 at `fidelity=60`). Strategy: first call `interval=max` to learn `[t_first, t_last]`,
  then re-pull in windows at the desired fidelity if the coarse pull hit the cap.
- **Dead/resolved tokens:** some resolved tokens return an **empty** `history` for interval
  queries and **HTTP 400** for `startTs/endTs` window queries. Both are handled as
  "no data available" (logged at debug, not fatal). Verified on resolved Iran markets.
- `/batch-prices-history` is **POST** `{"markets":[≤20 token ids], "start_ts","end_ts",
  "interval","fidelity"}` → `{"history": {"<tokenId>": [{t,p},...], ...}}`. Used to cut call
  volume during backfill.

### Data API `/trades` (verified)
- Param `market` = one or more **CONDITION IDs** (comma-separated), NOT token IDs.
- Each trade row: `proxyWallet`, `side` (BUY/SELL, taker perspective), `asset` (token id),
  `conditionId`, `size` (float, # shares), `price` (float 0..1), `timestamp` (unix
  **seconds** — verified ~1.77e9), `outcome`, `outcomeIndex`, `transactionHash`, plus
  profile fields (`title`,`slug`,`eventSlug`,`name`,`pseudonym`,...).
- **Known limitation (verified live):** offset-only pagination with **no time filter**, and
  the API rejects offsets past **3000** with HTTP 400 `"max historical activity offset of 3000
  exceeded"` (the docs' "10000" is not what the live API enforces). So only roughly the **most
  recent ~3000–3500 trades per market** are reachable here; the client treats that 400 as
  end-of-pagination. Deeper history needs the on-chain source (§E, pluggable). New trades are
  captured live via WS.
- Trade idempotency: a single `transactionHash` can contain several fills, so the natural
  key is the **tuple** `(transaction_hash, asset, side, price, size, proxy_wallet, timestamp)`.
  We store a deterministic `trade_uid = sha1(that tuple)` as PK and `INSERT OR IGNORE`.

### WebSocket market channel (verified spec, from AsyncAPI docs)
- Connect to `wss://ws-subscriptions-clob.polymarket.com/ws/market`, then send:
  `{"assets_ids":[...], "type":"market", "initial_dump":true, "level":2,
    "custom_feature_enabled":true}`.
- **Heartbeat:** client sends the literal text `"PING"` every ~10s; server replies `"PONG"`.
- **All WS timestamps are in MILLISECONDS** (REST is seconds) → normalize on ingest.
- One connection may subscribe to many token IDs (no documented per-IP cap). We still cap
  assets-per-connection (config `ws_max_assets_per_connection`, default 400) and run a small
  pool of connections to stay robust.
- Event types & key fields (each msg has `event_type`):
  - `book`: `asset_id`, `market`, `bids[]{price,size}`, `asks[]{price,size}`, `timestamp`, `hash`.
  - `price_change`: `market`, `price_changes[]{asset_id,price,size,side,hash,best_bid,best_ask}`,
    `timestamp`. (`size:"0"` = level removed.) Note the array is `price_changes` (plural).
  - `last_trade_price`: `asset_id`, `market`, `price`, `size`, `side`, `timestamp`,
    `transaction_hash?`, `fee_rate_bps?`.
  - `best_bid_ask` (needs custom_feature): `asset_id`, `market`, `best_bid`, `best_ask`,
    `spread`, `timestamp`.
  - `tick_size_change`: `asset_id`, `market`, `old_tick_size`, `new_tick_size`, `timestamp`.
  - `new_market` (needs custom_feature): `condition_id`/`market`, `clob_token_ids`, `tags`,
    `outcomes`, `question`, `slug`, `active`, … → used to auto-detect new matching markets.
  - `market_resolved` (needs custom_feature): `market`, `winning_asset_id`, `winning_outcome`, `tags`.
- Server may send a single message or a **JSON array of messages**; the parser handles both.

### Rate limits (verified, per 10s sliding window; exceeding throttles/queues, not rejects)
- Gamma: general 4000; `/events` 500; `/markets` 300; `/markets`+`/events` listing 900;
  `/tags` 200; `/public-search` 350; `/comments` 200.
- Data API: general 1000; `/trades` 200; `/positions` 150.
- CLOB market data: `/prices-history` 1000; `/book` 1500; `/books` 500; `/price` 1500;
  `/midpoint` 1500; tick size 200.
- Docs do not promise a `Retry-After` header, but we still read `retry_after_seconds` from
  any error body and honor it; otherwise exponential backoff w/ jitter on 429/5xx.
- Decision: a per-endpoint async **token-bucket** limiter sized to a safe fraction
  (default 50%) of each budget, so we never approach the throttling threshold.

### GDELT DOC 2.0 (verified)
- `https://api.gdeltproject.org/api/v2/doc/doc?query=...&mode=ArtList&format=json
   &maxrecords=N&startdatetime=YYYYMMDDHHMMSS&enddatetime=YYYYMMDDHHMMSS&sort=DateAsc`.
- **Rate limit: 1 request / 5 seconds per IP** (verified: rapid calls → HTTP 429 with a
  plaintext "limit requests to one every 5 seconds" body — NOT JSON). The news client
  serializes GDELT calls with a ≥5s spacing and tolerates non-JSON 429 bodies.
- `maxrecords` max 250 per call; long lifespans are fetched in time windows.

---

## 2. Stack & engineering choices

- **Python 3.11+ (dev on 3.12).** Plain `httpx` (async) + `websockets`, no Polymarket SDK —
  every read endpoint is unauthenticated, so HTTP is simplest and avoids SDK churn (per task §2H).
- **pydantic v2** models for all API objects and config (validation + clear shapes).
- **Storage: SQLite** via stdlib `sqlite3`, **WAL mode** (concurrent reads while the streamer
  writes), `busy_timeout`, `synchronous=NORMAL`. The data layer hides SQL behind a `Database`
  class with typed upsert methods so DuckDB/Postgres can be swapped later. All writes are
  **idempotent** (`INSERT … ON CONFLICT DO UPDATE` / `INSERT OR IGNORE`).
- **Timestamps:** every stored ts is **UTC epoch seconds** (INTEGER). REST seconds are used
  as-is; WS milliseconds are `//1000`. A `to_utc_seconds()` helper auto-detects ms vs s by
  magnitude (> 1e12 ⇒ ms) as a safety net.
- **Rate limiting:** `ratelimit.py` async token-bucket keyed per endpoint; `clients/base.py`
  wraps httpx with the limiter + `tenacity` retry (exp backoff + jitter on 429/5xx, honoring
  `retry_after_seconds`).
- **Resumability:** `checkpoints` table stores `(module, key) -> cursor` (last ts / last
  offset). Backfill resumes from the checkpoint and never duplicates rows.
- **Concurrency model:** discovery/backfill/news/features are async coroutines; the realtime
  streamer is a long-lived async task with auto-reconnect (exp backoff), resubscribe, and a
  PING heartbeat. `run` orchestrates all of them with graceful shutdown on SIGINT/SIGTERM.
- **Logging:** `structlog` with a console renderer + a rotating JSON file in `logs/`.
- **Config:** single `config.yaml` (pydantic-validated); `.env` for any secrets (none needed
  for read-only — GDELT needs no key). `config.example.yaml` ships seeded for geopolitics.

---

## 3. Schema (SQLite; see `storage/schema.sql`)

- `markets(condition_id PK, slug, question, description, outcomes JSON, token_id_yes,
   token_id_no, end_date, start_date, neg_risk, closed, active, enable_order_book, volume,
   liquidity, event_slug, tags JSON, first_seen_ts, last_updated_ts)`
- `price_history(token_id, ts, price, PRIMARY KEY(token_id, ts))`
- `trades(trade_uid PK, transaction_hash, condition_id, token_id, outcome, outcome_index,
   side, size, price, proxy_wallet, ts)` — dedup via `trade_uid` (sha1 of natural tuple).
- `book_snapshots(id PK, token_id, ts, bids JSON, asks JSON, best_bid, best_ask, spread,
   hash, source)` — `source` ∈ {`ws_book`, `ws_bba`}.
- `lifecycle_events(id PK, condition_id, token_id, event_type, payload JSON, ts)`
- `news(id PK, market_condition_id, title, url, domain, published_ts, source, query_used,
   UNIQUE(market_condition_id, url))`
- `volume_buckets(token_id, bucket_start_ts, bucket_seconds, volume, notional, trade_count,
   buy_size, sell_size, vwap, PRIMARY KEY(token_id, bucket_seconds, bucket_start_ts))`
- `features(token_id, bucket_start_ts, bucket_seconds, volume, vol_mean, vol_std, vol_zscore,
   vol_ewma, price_open, price_close, price_change, abs_price_change, divergence_flag,
   PRIMARY KEY(token_id, bucket_seconds, bucket_start_ts))`
- `checkpoints(module, key, cursor, updated_ts, PRIMARY KEY(module, key))`

All `*_ts` columns are UTC epoch **seconds**.

---

## 4. Derived metrics (features module) — math

Per token, per bucket size (default 60s and 300s):
- `volume = Σ size`, `notional = Σ size·price`, `trade_count`, `buy_size`, `sell_size`,
  `vwap = notional/volume`, imbalance = `(buy_size − sell_size)`.
- Rolling baseline over the previous `N` buckets (default 60, configurable), computed on a
  per-token time-ordered series:
  - `vol_mean`, `vol_std` (population std of the trailing window, **excluding** the current
    bucket), `vol_zscore = (volume − vol_mean) / vol_std` (0 when std==0).
  - `vol_ewma` with configurable half-life.
- `price_change = price_close − price_open` within the bucket (from trade prices; falls back
  to price_history if no trades in bucket).
- `divergence_flag = (vol_zscore ≥ z_thresh) AND (|price_change| ≤ pc_thresh)` — the
  "high volume but price hasn't moved yet" signal for downstream anomaly work. **We only
  compute & store it. No action is triggered.**

---

## 5b. Shock capture (`shocks.py`) — news-trigger price dynamics

Goal: record the price dynamics around sudden, news-triggered moves (missile/strike/
ceasefire-break) — 24h before and 24h after the move — to study how the market absorbs the
trigger. Verified empirical facts that shaped it:

- **Resolved markets almost never serve CLOB price history** (probed: only ~1 of 60 recent
  closed markets returned a series; the rest empty). But a market whose outcome was *just*
  decided by a shock is typically **still open or very recently closed and DOES serve full
  1-min history** — so we target those rather than long-resolved markets.
- **48h at 1-min fidelity = 2,880 points**, comfortably under the ~10k response cap → the
  whole ±24h window is **one** `/prices-history` call (`startTs`/`endTs`/`fidelity=1`).
- **Detection:** a coarse hourly (`fidelity=60`) `interval=max` pass locates the steepest move
  via a tight **trough→peak / peak→trough** scan within `detect_window_hours`; we re-detect on
  the fine window and keep only moves ≥ `min_move` (so coarse blips that vanish at 1-min are
  dropped). Headline magnitude = the steep leg's signed Δ (robust to round-trips whose *net*
  pre/post change is small).
- **Absorption** = time from move start until price first enters and **stays** within
  `settle_tolerance` of the settled level for ≥ `min_stable_minutes` (else "not settled in
  window"). The detection/measurement math is pure and unit-tested (`tests/test_shocks.py`).
- Trades in the window are pulled best-effort (Data API ~3000-recent cap; for a market that
  resolved near the window, those recent trades usually fall inside it). Stored in
  `shock_events` + the fine series in `price_history`.

## 5. On-chain deep backfill (pluggable, optional)
`clients/onchain.py` defines an `OnchainTradeSource` interface and a `GoldskyClickHouse`
stub (CryptoHouse SQL) behind the same storage interface. The core build works without it;
enabling it requires only setting `onchain.enabled: true` and a query endpoint in config.
This is the documented path past the Data API ~10k-trade cap.
