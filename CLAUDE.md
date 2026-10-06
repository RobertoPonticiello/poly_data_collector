# CLAUDE.md

Guidance for Claude Code (and humans) working in this repository.

## What this repo is

A personal, **read-only** Polymarket data collector with **two independent domains**:

- **`bitcoin/`** — high-frequency tick collection of BTC Up/Down (5m, 15m) and above-strike (60m)
  markets, plus the Chainlink BTC/USD feed. Runs as systemd services on a VPS. Output: JSONL.
- **`geopolitics/`** — an installable Python package (`polymkt` CLI) that discovers conflict/war
  markets, backfills history, streams live, aligns news (GDELT), and captures "shocks".
  Output: SQLite.

They share nothing but this repo and the read-only principle. Treat them as separate projects.

## 🚨 The one hard rule: never touch `mmbot`

The Bitcoin collectors run on the VPS **`polybot-MMMR`** (DigitalOcean, `64.227.184.143`,
SSH `root@`). **The same VPS also runs `mmbot`, a LIVE trading bot operating on a real wallet.**

- **Never** stop, restart, edit, reconfigure, or resource-starve `mmbot`. Never run anything that
  could affect it (no reboots, no broad `pkill`, no filling the disk, no firewall changes).
- Only ever act on the units `btcbot1`, `btcbot2`, `btcbot3`, `chainlink-btcusd`.
- Before and after any VPS change, verify: `systemctl is-active mmbot` is `active` **and**
  `systemctl show -p MainPID --value mmbot` is unchanged (last known PID: 118466).
- Prefer read-only operations on the VPS (`rsync` pulls, `systemctl status`, `journalctl`).
  Scope every command narrowly to the `btcbot*` / `chainlink-btcusd` services.

## Domain: bitcoin/

- **Source of truth** for the deployed code is `bitcoin/collectors/`. The VPS copies live at
  `/home/btcbot{1,2,3}/...-repo/` and `/home/btcbot1/chainlink-recorder/`. Keep them in sync by
  `rsync`-ing a changed file out, then `systemctl restart <unit>`.
- **Target price ("Price To Beat")**: Polymarket resolves on the **Chainlink BTC/USD** stream.
  The strike of a window opening at instant `T` = the Chainlink tick with `timestamp == T`
  (feed is ~1 tick/sec, second-aligned). The collectors can't capture the exact `:00` tick
  (late discovery + ~10s reconnect gap at rollover), so their inline `target_price` is
  best-effort. **The authoritative strike is the continuous `chainlink-btcusd` recorder** — the
  boundary tick is also the previous window's close. Use `tools/extract_strikes.py` to derive it.
  (Validated to the cent vs. the UI: 15:50 UTC 2026-06-09 → 61,291.45.)
- The feed that matters is the RTDS topic `crypto_prices_chainlink`, symbol `btc/usd` — **not**
  `crypto_prices`/`btcusdt` (that's a different, non-resolution ticker; an earlier bug used it).
- Collectors exit/restart per window (`Restart=always`); the recorder runs continuously
  (`--hours 0`). `tools/` are stdlib-only; `collectors/` need `websockets, aiohttp, tzdata`.
- Granularity is the goal: keep all feeds (Chainlink + Coinbase + Bybit + order book) and avoid
  adding throttles — the user wants as many observations per second as possible.

## Domain: geopolitics/

- Installable package. Work from inside `geopolitics/`:
  ```bash
  cd geopolitics
  python3 -m venv .venv && . .venv/bin/activate && pip install -e ".[dev]"
  pytest -q          # tests live in geopolitics/tests
  polymkt run        # or: discover / backfill / news / features / stream / shocks / status
  ```
- **READ-ONLY scope**: never implement order placement, wallet signing, key/fund handling, or any
  authenticated trading endpoint. All endpoints used are public. The `divergence_flag` is computed
  and stored only — no action is triggered.
- Live-verified API quirks (JSON-encoded array fields, 3000-trade offset cap, resolved markets
  serving no price history, etc.) are documented in `geopolitics/DECISIONS.md` — read it before
  coding against the API. Ground assumptions by hitting the live API and inspecting real JSON.
- Config is `geopolitics/config.yaml` (seeded for US–Iran / Middle East). Data → SQLite at
  `geopolitics/data/polymarket.db` (git-ignored).

## Conventions

- **Timestamps are UTC.** BTC windows are floored to their interval boundary in UTC; the
  Polymarket UI shows ET (NY) — keep that in mind when matching windows to the UI.
- **Data is tracked in git** under `bitcoin/data/**` on purpose (this repo doubles as the data
  archive). Regenerable artifacts (venvs, `__pycache__`, SQLite DB, logs) are git-ignored.
- Don't commit or push unless asked. If asked, branch off `main` first.
- Docs are in English to match the codebase.

## Quick health check (read-only, safe)

```bash
ssh root@64.227.184.143 'for s in mmbot chainlink-btcusd btcbot1 btcbot2 btcbot3; do \
  printf "%-18s %s\n" "$s" "$(systemctl is-active $s)"; done; \
  echo "mmbot PID: $(systemctl show -p MainPID --value mmbot)"'
```
