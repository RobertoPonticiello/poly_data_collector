# Claude Code Task — Build an Autonomous, Read‑Only Polymarket Market‑Discovery & Data‑Collection System

> Paste this whole file into Claude Code as the task. It is self‑contained.

---

## 0. Operating mode (read this first)

- **Work fully autonomously, end to end.** Do not stop to ask me for confirmation or choices. Make reasonable engineering decisions, write them down in `DECISIONS.md`, and keep going until the system is built, tested, and runnable.
- **Treat the API facts in §2 as a starting point, not gospel.** Polymarket's API changes. Before you write code against any endpoint, fetch and read the live docs:
  - Master index (lists every page + all OpenAPI/AsyncAPI specs): `https://docs.polymarket.com/llms.txt`
  - Any docs page is available as clean markdown by appending `.md` to its URL.
  - Machine specs: `gamma-openapi.yaml`, `clob-openapi.yaml`, `data-openapi.yaml` (linked from `llms.txt`).
- **Ground every assumption in reality.** Hit the live API with a small query, print and inspect the *actual* JSON, confirm field names/shapes, and only then build on what you observed. Never code against a schema you haven't seen returned.
- **Iterate and self‑correct.** Run it, read the errors, fix them, re‑run. Add tests. Do not hand back code you haven't executed.
- **Hard scope boundary — READ‑ONLY.** This system only *discovers markets and collects/stores data*. You must **NOT** implement order placement, trading, wallet signing, or any handling of private keys or funds, and must not call authenticated trading endpoints. (All market‑data read endpoints below require **no authentication** and are **not** geo‑restricted; only order placement is restricted.)
- **Deliverable:** a runnable, documented Python project with a clear `README.md` and an example config, startable with one or two commands.

---

## 1. Goal

Given a config describing the topics/markets I care about (**default: geopolitics — US–Iran, Middle East, conflict/ceasefire markets**), the system automatically:

1. **Discovers** all matching Polymarket markets, both active and resolved/historical.
2. **Backfills** their history: price time‑series, executed trades, and volume derived from trades.
3. **Ingests** new data in real time via WebSocket (price changes, trades, order‑book snapshots, lifecycle events).
4. **Aligns timestamped news** to each market (so I can later test "did public news precede the price move?").
5. **Stores** everything in a clean, queryable local database, plus derived per‑market metrics.
6. **Runs continuously, resumably, idempotently, rate‑limit‑aware**, with logging and data‑quality checks.

> **Downstream purpose (do NOT build now):** anomaly detection on volume/price for geopolitical markets (e.g. volume z‑scores, volume‑vs‑price divergence to flag possible informed flow ahead of the public). Design the schema and the derived‑metrics module so this plugs in cleanly later.

---

## 2. Data sources (verified against the official docs — re‑verify via `llms.txt`)

### Base URLs
- **Gamma API** (discovery): `https://gamma-api.polymarket.com`
- **CLOB API** (price history, order book): `https://clob.polymarket.com`
- **Data API** (public trades, holders, activity): `https://data-api.polymarket.com`
- **WebSocket market channel** (real‑time): `wss://ws-subscriptions-clob.polymarket.com/ws/market`
- **On‑chain analytics**: Goldsky (`docs.goldsky.com/chains/polymarket`), Dune (`dune.com`), Allium.

### A. Discovery — Gamma API
Three strategies (use tags + events as the backbone):
- **By tag:** first `GET /tags` to resolve tag IDs **dynamically by name/slug at runtime** (do not hardcode numeric IDs — they change). Then `GET /events?tag_id={id}&active=true&closed=false` (and again with `closed=true` for historical). Optional: `related_tags=true`, `exclude_tag_id={id}`.
- **By slug:** `GET /events?slug={slug}` or `GET /events/slug/{slug}`; same for `/markets`.
- **All markets:** `GET /events?active=true&closed=false&limit=100&offset=...` — events contain their markets, so this minimizes calls.
- **Text search:** `GET /public-search?q=...` (useful to seed topics like "Iran ceasefire", "Strait of Hormuz", "US Iran").
- **Ordering:** `order` ∈ {`volume_24hr`,`volume`,`liquidity`,`start_date`,`end_date`,`competitive`,`closed_time`}, `ascending` (default `false`).
- **Pagination:** `limit` + `offset` (also keyset/cursor variants exist — prefer keyset for large historical pulls if available).
- Each **market object** exposes (confirm exact names against live JSON): `conditionId` (0x + 64 hex), `clobTokenIds` (array of **two** big‑integer strings = the Yes/No outcome **token/asset IDs**), `outcomes`, `slug`, `question`, **`description` (the resolution rules — store this verbatim)**, `endDate`, `volume`, `liquidity`, `closed`/`active`, `negRisk` flag.

### B. Historical PRICE — CLOB API
- `GET /prices-history?market={TOKEN_ID}&startTs={unix}&endTs={unix}&interval={max|all|1m|1w|1d|6h|1h}&fidelity={minutes}`
  - **`market` here is the TOKEN/ASSET ID** (one of `clobTokenIds`), i.e. **per outcome** — *not* the conditionId.
  - Response: `{ "history": [ { "t": <unix_seconds>, "p": <price 0..1> }, ... ] }`.
  - For long ranges at fine `fidelity`, results can be capped: first call with `interval=max` to learn the full range, then re‑pull in **time windows** (`startTs`/`endTs`) at the desired fidelity and stitch.
- `GET /batch prices-history` (see `get-batch-prices-history`) — fetch several markets' price history in one request; use it to cut call volume.

### C. Executed TRADES & VOLUME — Data API
- `GET /trades?market={CONDITION_IDS}&limit={≤10000}&offset={≤10000}&takerOnly={bool}&side={BUY|SELL}&filterType={CASH|TOKENS}&filterAmount={n}`
  - **`market` here is one or more CONDITION IDs** (comma‑separated) — *not* token IDs. Mutually exclusive with `eventId`.
  - Each trade returns: `proxyWallet`, `side`, `asset` (the token ID), `conditionId`, `size`, `price`, `timestamp` (unix), `outcome`, `outcomeIndex`, `transactionHash`, plus profile fields. → You can compute **volume per market and per outcome**, and **per‑wallet flow** (`proxyWallet`).
  - **Known limitation:** pagination is `offset`‑only and **capped at 10000**, with **no time filter** → via this endpoint you can only retrieve roughly the most recent ~10k trades per market. For deeper historical trade/volume, use **on‑chain** (§E). Going forward, capture trades live via WebSocket (§D), so depth stops mattering for new data.
- Also useful: `Get top holders for markets`, `Get user activity`, and Misc `Get live volume for an event`, `Get open interest`.

### D. Real‑time — WebSocket market channel
- Connect to `wss://ws-subscriptions-clob.polymarket.com/ws/market`, then send:
  ```json
  { "assets_ids": ["<token_id_1>", "<token_id_2>", ...], "type": "market", "custom_feature_enabled": true }
  ```
  - **One connection can subscribe to many token IDs** — batch all tracked tokens into as few connections as possible and keep the concurrent‑connection count small (verify any per‑IP connection cap in the WSS docs).
- Event types (each message has `event_type`):
  - `book` — full L2 snapshot (`bids`/`asks` arrays of `{price,size}`); emitted on subscribe and when a trade changes the book.
  - `price_change` — order placed/cancelled; `size:"0"` means the level was removed.
  - `last_trade_price` — a trade executed (`price`, `side`, `size`, `timestamp` in **ms**).
  - `best_bid_ask` — best bid/ask/spread (needs `custom_feature_enabled`).
  - `tick_size_change`, `new_market`, `market_resolved` (last two need `custom_feature_enabled`; `new_market` carries full metadata incl. `tags`, `condition_id`, `clob_token_ids` → use it to auto‑detect new markets matching my topics; `market_resolved` carries `winning_outcome`).
- Persist `book` snapshots periodically (e.g. every change or every N seconds) — **historical order‑book depth is not available from any REST endpoint, so the only way to have it is to capture it live.**

### E. Deep historical / full ledger — on‑chain (optional enhancement)
All trades settle on Polygon. For complete historical trades/volume beyond the Data API cap:
- **Goldsky** — streaming pipelines of Polymarket on‑chain activity into your own DB; or query via their **ClickHouse / CryptoHouse** (`crypto.clickhouse.com`) with SQL.
- **Dune** — SQL + dashboards (starter queries exist for Volume, TVL, Open Interest; community dashboards by hildobby et al.).
- **Allium** — historical predictions data.
Treat this as a pluggable "deep backfill" source behind the same storage interface; the core build must work without it.

### F. News — for the "news vs price" alignment
- Default free source: **GDELT** (timestamped global news, keyword + time filtering). Use the GDELT DOC 2.0 API — **verify its current endpoint/params from GDELT's docs** before coding. Make the news layer a small pluggable `NewsSource` interface so another provider can be dropped in.
- For each tracked market, derive keywords from `question`/`description` (or from config overrides), fetch articles across the market's lifespan, and store `{title, url, domain, published_ts (UTC), market_id, source}`.

### G. Rate limits (official — enforced via Cloudflare throttling; exceeding **delays/queues** rather than rejecting, on sliding windows)
- **Gamma:** general 4,000/10s; `/events` 500/10s; `/markets` 300/10s; `/markets`+`/events` listing 900/10s; `/tags` 200/10s; `/public-search` 350/10s.
- **Data API:** general 1,000/10s; `/trades` 200/10s; `/positions` 150/10s.
- **CLOB market data:** `/prices-history` 1,000/10s; `/book` 1,500/10s; `/books` 500/10s; `/midpoint` 1,500/10s; `/spread` (see docs).
- Build the HTTP client to stay **well under** these per‑endpoint budgets, with retry/backoff on 429/5xx, and honor any `retry_after_seconds` returned in error bodies.

### H. SDKs (optional)
There is now a **unified Polymarket Python SDK** (`/dev-tooling/python`) and a TypeScript SDK, plus the older `py_clob_client`. **For a read‑only collector, plain HTTP (`httpx`) + a WebSocket client is the simplest and most robust choice** (no auth needed for any read endpoint) — prefer that and avoid SDK churn. If you do use an SDK, confirm the current package from the docs.

---

## 3. Functional requirements

1. **Config‑driven targeting.** A single `config.yaml` defines what to track: a list of topics, each with: tag name(s)/slug(s) to resolve, free‑text search seeds, explicit market/event slugs, optional news keywords, and global settings (backfill start date, price `fidelity`, volume bucket sizes, DB path, poll intervals). Ship a default config seeded for geopolitics (US–Iran, Strait of Hormuz, Middle East ceasefire/conflict).
2. **Discovery module.** Resolve tags → enumerate matching events/markets (active **and** closed) → dedupe → upsert market metadata **including `description`/resolution rules and both token IDs** → maintain a "tracked markets" set. Re‑run on a schedule and pick up newly created markets (also via the WS `new_market` event).
3. **Historical backfill module.** For each tracked market/token: pull full **price history** (windowed + stitched), and **recent trades** from the Data API; aggregate trades into **volume buckets**. Make backfill **resumable** via per‑market checkpoints; never duplicate rows (idempotent upserts).
4. **Real‑time ingestion module.** Subscribe via WebSocket to all tracked token IDs; persist `last_trade_price`, `price_change`, periodic `book` snapshots, `best_bid_ask`, and lifecycle events. Auto‑reconnect with exponential backoff; resubscribe on reconnect; de‑duplicate against backfilled data.
5. **News module.** Per tracked market, fetch and store timestamped news (GDELT default), keyed to the market and normalized to UTC.
6. **Derived‑metrics module** (read‑only analytics that make the data immediately useful and prepare the downstream anomaly work): per market and per outcome, compute and store, for fixed buckets (e.g. 1‑min and 5‑min): bucket **volume** (Σ size), **notional** (Σ size·price), **trade count**, **buy/sell imbalance**; a **rolling baseline** (mean+std and an EWMA) of bucket volume; the current bucket's **volume z‑score**; the bucket **price change**; and a **volume‑price‑divergence** flag (high volume z‑score with small |price change| — the "something is happening but price hasn't moved yet" case). Store as a `features` table. Do **not** trigger any action — just compute and store.
7. **Orchestration / CLI.** Subcommands: `discover`, `backfill`, `stream`, `news`, `features`, `status`, and a `run` that orchestrates everything (periodic discovery + backfill of new markets, continuous streaming, periodic features/news). Graceful shutdown; safe to stop and restart.
8. **Observability & data quality.** Structured logging; a `status` command summarizing tracked markets, row counts per table, last update times, detected gaps, and reconnection stats. Add checks for time gaps in price history and duplicate trades.

---

## 4. Data model (SQLite default; design the data layer to allow DuckDB/Postgres later)

Tables (refine field names against real API responses):
- `markets` — `condition_id` (PK), `slug`, `question`, `description`, `outcomes` (JSON), `token_id_yes`, `token_id_no`, `end_date`, `neg_risk`, `closed`, `active`, `volume`, `liquidity`, `first_seen_ts`, `last_updated_ts`.
- `price_history` — `token_id`, `ts` (UTC), `price`; PK (`token_id`,`ts`).
- `trades` — `transaction_hash`, `condition_id`, `token_id`, `outcome`, `side`, `size`, `price`, `proxy_wallet`, `ts` (UTC); dedupe on (`transaction_hash`,`token_id`,`ts`,`proxy_wallet`) or the best natural key you observe.
- `book_snapshots` — `token_id`, `ts`, `bids` (JSON), `asks` (JSON), `best_bid`, `best_ask`, `spread`, `source` (`ws_book`/`ws_bba`).
- `lifecycle_events` — `condition_id`, `event_type` (`new_market`/`market_resolved`/`tick_size_change`), `payload` (JSON), `ts`.
- `news` — `id`, `market_condition_id`, `title`, `url`, `domain`, `published_ts` (UTC), `source`, `query_used`.
- `volume_buckets` — `token_id`, `bucket_start_ts`, `bucket_seconds`, `volume`, `notional`, `trade_count`, `buy_size`, `sell_size`.
- `features` — `token_id`, `bucket_start_ts`, `bucket_seconds`, `vol_zscore`, `vol_ewma`, `price_change`, `divergence_flag`.
- `checkpoints` — `module`, `key` (e.g. token_id), `cursor` (last ts/offset), `updated_ts`.

**Timestamp discipline:** store everything in **UTC**. Detect and normalize epoch units (prices‑history `t` and Data API `timestamp` are seconds; WS timestamps are milliseconds).

---

## 5. Non‑functional / engineering requirements

- **Rate‑limit‑aware HTTP client** with a per‑endpoint token‑bucket/limiter encoding the §2G budgets, plus retry + exponential backoff with jitter on 429/5xx and respect for `retry_after_seconds`.
- **Idempotent writes** everywhere (UPSERT / INSERT‑OR‑IGNORE); re‑running any module must not duplicate or corrupt data.
- **Resumable** backfill via the `checkpoints` table.
- **Config & secrets:** all config in `config.yaml`; anything secret (none expected for read‑only) in `.env` (never hardcode). Provide `config.example.yaml` and `.env.example`.
- **Robust WebSocket:** heartbeat/ping handling, auto‑reconnect with backoff, resubscribe, and reconciliation with REST after gaps.
- **Logging:** structured (e.g. `structlog` or stdlib logging with JSON), levels configurable; a rotating file + console.
- **Tests:** `pytest` covering at least the trade→volume‑bucket aggregation, the z‑score/divergence math, timestamp normalization, idempotent upserts, and WS message parsing (with recorded sample payloads).
- **Project hygiene:** type hints + `pydantic` models for API objects; `ruff`/`black`; `pyproject.toml`; clear module layout, e.g.:
  ```
  polymkt_collector/
    config.py  clients/{gamma,clob,data,ws,news,onchain}.py
    discovery.py  backfill.py  realtime.py  features.py  news.py
    storage/{db.py,models.py,schema.sql}  ratelimit.py  cli.py
  config.example.yaml  .env.example  README.md  DECISIONS.md  tests/
  ```
- **README** must explain setup, config, every CLI command, the schema, the trades‑depth limitation + how to enable the on‑chain deep backfill, and how to query the resulting DB.

---

## 6. Suggested stack
Python 3.11+, `httpx` (async), `websockets`, `pydantic`, `PyYAML`, `pandas` (+ optional `duckdb`/`pyarrow` for Parquet export), `tenacity` (retries), `structlog`, `pytest`. SQLite via stdlib `sqlite3` with WAL mode for concurrent read during ingestion. Use these unless you find something clearly better — and justify any substitution in `DECISIONS.md`.

---

## 7. First steps (do these before scaffolding)
1. `web fetch` / curl `https://docs.polymarket.com/llms.txt`, then read the `.md` pages for: fetching‑markets, prices‑history, batch‑prices‑history, the Data API `/trades`, the WSS market channel, rate‑limits, and the resolution concept. Skim the three OpenAPI specs.
2. Make **live probe calls** and print real JSON: `GET /tags`; `GET /public-search?q=Iran ceasefire`; an `/events?...` listing for a geopolitics tag; one `/prices-history` for a known token ID; one Data API `/trades?market={conditionId}`; and a short WebSocket session subscribing to a couple of token IDs. Confirm field names and the **conditionId ↔ token/asset ID** mapping before writing the clients.
3. Write `DECISIONS.md` with the schema and choices, then scaffold and build module by module, testing each against the live API as you go.

---

## 8. Definition of done
- One command sets up the env; one command (`run`) starts the system. From a fresh DB it: discovers geopolitics markets (active + closed), backfills price + trades + volume, starts the WebSocket stream, fetches news, computes features, and populates every table.
- `status` shows tracked markets and healthy, growing data.
- Tests pass.
- **End‑to‑end demo:** point it at the US–Iran ceasefire markets (e.g. search "Iran ceasefire" / "Strait of Hormuz"), backfill, and show the stored price history, the per‑minute volume buckets, the volume z‑score / divergence features, and the aligned news rows around late May 2026 — so I can eyeball whether news preceded the price move.
- README documents everything, including the trades‑depth limit and the optional on‑chain deep backfill.

**Reminder of the boundary:** read‑only data collection only. No trading, no order placement, no private keys, no funds.
