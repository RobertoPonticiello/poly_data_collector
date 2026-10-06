# poly_data_collector

Personal, **read-only** data collection from [Polymarket](https://polymarket.com), across two
independent domains:

| Domain | Folder | What it collects | Storage |
|---|---|---|---|
| **₿ Bitcoin** | [`bitcoin/`](bitcoin/) | High-frequency ticks for BTC *Up/Down* (5m, 15m) and *above-strike* (60m) markets — order book, trades, multi-exchange BTC prices, and the **Chainlink BTC/USD** feed Polymarket resolves on. | JSONL (one row per event) |
| **🌍 Geopolitics** | [`geopolitics/`](geopolitics/) | Conflict / ceasefire / war markets (default: US–Iran / Middle East) — discovery, price history, trades, order-book snapshots, **time-aligned news (GDELT)**, and sudden-move "shock" capture. | SQLite (queryable) |

The two domains are deliberately separate: different cadence (sub-second ticks vs. event-driven),
different storage, different deployment. They share only this repo and the read-only principle.

> ## ⚠️ READ-ONLY — no trading
> Nothing here places orders, signs transactions, or touches wallets/keys/funds. Every endpoint
> used is public and unauthenticated. See each domain's README for its scope boundary.

---

## Repository layout

```
poly_data_collector/
├── README.md            # ← you are here (overview of both domains)
├── CLAUDE.md            # working notes for Claude Code / contributors
│
├── bitcoin/             # ₿ high-frequency BTC tick collector (runs on a VPS)
│   ├── README.md
│   ├── collectors/      # deployed source-of-truth: 3 collectors + Chainlink recorder + systemd unit
│   ├── tools/           # local analysis: strike extraction & dataset viewer
│   └── data/            # collected datasets (btc5m / btc15m / btc60m / chainlink / samples)
│
└── geopolitics/         # 🌍 conflict-market collector (installable Python package)
    ├── README.md
    ├── pyproject.toml    # `polymkt` CLI
    ├── config.yaml       # what to track (seeded for US–Iran)
    ├── polymkt_collector/
    ├── tests/
    └── docs/             # the original build spec
```

---

## Quickstart

### Bitcoin
The collectors run as systemd services on the VPS `polybot-MMMR`
(DigitalOcean, `64.227.184.143`). Locally you analyze the pulled data:

```bash
cd bitcoin
# exact strike ("Price To Beat") per window from the continuous Chainlink log
python3 tools/extract_strikes.py data/chainlink/chainlink_btcusd_2026-06-09.jsonl --window-sec 300
# inspect a collected window (BTC vs target + YES/NO book)
python3 tools/view_btc.py data/samples/btc5m_2026-06-09_1530UTC.jsonl
```
See [bitcoin/README.md](bitcoin/README.md) for the VPS services, the target-price logic, and how to pull data.

### Geopolitics
```bash
cd geopolitics
python3 -m venv .venv && . .venv/bin/activate && pip install -e .
polymkt run        # discovery + backfill + news + features, then live stream
```
See [geopolitics/README.md](geopolitics/README.md) for the CLI, data model, and shock capture.

---

## ⚠️ Shared VPS warning
The Bitcoin collectors live on the **same VPS as `mmbot`, a live trading bot operating on a real
wallet**. `mmbot` must never be touched, stopped, or otherwise affected by any operation here.
This is the single hardest constraint in the repo — details in [CLAUDE.md](CLAUDE.md).
