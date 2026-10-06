# ₿ Bitcoin — Polymarket high-frequency tick collector

Collects tick data for Polymarket **BTC Up/Down** (5m, 15m) and **"bitcoin above strike"** (60m)
markets, plus the **Chainlink BTC/USD** feed Polymarket actually resolves on, at the highest
granularity available (multiple observations per second).

The collectors run as **systemd services on the VPS `polybot-MMMR`**
(DigitalOcean, `64.227.184.143`). This folder is the source-of-truth for that code plus the
local analysis tools and the pulled datasets.

> ## ⚠️ The same VPS runs `mmbot` — a LIVE trading bot on a real wallet.
> Never stop, edit, restart, or otherwise affect it. Only ever touch the `btcbot*` and
> `chainlink-btcusd` units. See [../CLAUDE.md](../CLAUDE.md).

---

## Layout

```
bitcoin/
├── collectors/                      # deployed to the VPS (source-of-truth)
│   ├── btc5m_collector.py           #   btcbot1  — BTC Up/Down 5m
│   ├── btc15m_collector.py          #   btcbot2  — BTC Up/Down 15m
│   ├── btc60m_collector.py          #   btcbot3  — BTC above-strike 60m
│   ├── chainlink_btcusd_recorder.py #   chainlink-btcusd — continuous BTC/USD recorder
│   ├── chainlink-btcusd.service     #   systemd unit for the recorder
│   └── requirements.txt             #   websockets, aiohttp, tzdata
├── tools/                           # local analysis
│   ├── extract_strikes.py           #   exact per-window strike from the Chainlink log (stdlib)
│   ├── view_btc.py                  #   human-readable terminal timeline of a window (stdlib)
│   ├── plot_btc.py                  #   graphical charts (matplotlib + pandas)
│   └── capture_strike.py            #   ad-hoc: capture & isolate a strike at a boundary (stdlib)
└── data/                            # collected datasets (tracked in git)
    ├── btc5m/  btc15m/  btc60m/     #   raw collector streams, one JSONL per day
    ├── chainlink/                   #   continuous Chainlink BTC/USD ticks
    └── samples/                     #   curated single-window datasets
```

## Services on the VPS

| Service | Source file here | Role | Data on VPS |
|---|---|---|---|
| `btcbot1` | `collectors/btc5m_collector.py` | BTC Up/Down **5m** | `/home/btcbot1/btcbot1-repo/data/polymarket_btc5m_<date>.jsonl` |
| `btcbot2` | `collectors/btc15m_collector.py` | BTC Up/Down **15m** | `/home/btcbot2/btcbot2-repo/data/polymarket_btc15m_<date>.jsonl` |
| `btcbot3` | `collectors/btc60m_collector.py` | BTC **above-strike 60m** | `/home/btcbot3/btcbot3-repo/data/polymarket_btc60m_<date>.jsonl` |
| `chainlink-btcusd` | `collectors/chainlink_btcusd_recorder.py` | **continuous** Chainlink BTC/USD recorder (authoritative strike source) | `/home/btcbot1/chainlink-recorder/data/chainlink_btcusd_<date>.jsonl` |

The three collectors exit and restart at each window rollover (`Restart=always`); the recorder
stays connected 24/7 (`--hours 0`).

## The target price ("Price To Beat")

Polymarket resolves on the **Chainlink BTC/USD data stream**
(`https://data.chain.link/streams/btc-usd`). The strike of the window opening at instant **T** is
the **Chainlink tick whose timestamp == T** — the feed pushes ~1 tick/second, aligned to the
second, so there is a clean tick exactly at every `:00` boundary.

- The collectors **cannot** capture the exact `:00` tick: they discover the window after it opens
  and have a ~10s reconnect gap at each rollover, so their inline `target_price` is *best-effort*.
- ➡️ **The exact strike comes from the continuous recorder.** The strike of any window = the tick
  at its boundary in the recorder log — which is also the *close* of the previous window
  (contiguous windows share the boundary tick).

Validated to the cent against the live Polymarket UI (window 15:50 UTC, 2026-06-09 → `61,291.45`).

## Local workflow

```bash
cd bitcoin

# 1) Pull fresh data from the VPS (read-only rsync; never touches mmbot)
rsync -avz root@64.227.184.143:/home/btcbot1/chainlink-recorder/data/ data/chainlink/
rsync -avz root@64.227.184.143:/home/btcbot1/btcbot1-repo/data/        data/btc5m/

# 2) Exact strike per window (300=5m, 900=15m, 3600=60m); optional CSV
python3 tools/extract_strikes.py data/chainlink/chainlink_btcusd_2026-06-09.jsonl \
        --window-sec 300 --csv strikes_5m.csv

# 3) Inspect a collected window in the terminal: BTC vs target + YES/NO book timeline
python3 tools/view_btc.py data/samples/btc5m_2026-06-09_1530UTC.jsonl --every 15
#   add --window <slug|window_start_unix> to pick a specific window in a multi-window file

# 4) Graphical charts (saves a PNG; add --show for an interactive window)
#    collector window -> 2 panels: BTC vs strike (top) + market probability (bottom)
python3 tools/plot_btc.py data/samples/btc5m_2026-06-09_1530UTC.jsonl --strike 61277.76
#    Chainlink recorder -> BTC/USD line with window boundaries
python3 tools/plot_btc.py data/chainlink/chainlink_btcusd_2026-06-09.jsonl --window-sec 300
```

`plot_btc.py` needs matplotlib + pandas (`pip install matplotlib pandas`); `--strike` overrides
the collector's best-effort target with the exact value from `extract_strikes.py`.

To run a collector locally for testing, make a venv from `collectors/requirements.txt`
(git-ignored as `.venv-local/`) and run e.g.
`python collectors/btc5m_collector.py --out /tmp/btc5m --hours 0.1`.

## Deploying a code change to the VPS

1. Edit the relevant file under `collectors/`.
2. `rsync` it to the matching `/home/btcbot*/...-repo/` path (the recorder lives under
   `/home/btcbot1/chainlink-recorder/`).
3. `systemctl restart btcbot1` (or `btcbot2` / `btcbot3` / `chainlink-btcusd`).
4. **Verify `mmbot` is still `active` with an unchanged PID** before and after.
