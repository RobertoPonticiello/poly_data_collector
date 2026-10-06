#!/usr/bin/env python3
"""Cattura il feed Chainlink BTC/USD (RTDS) e isola lo strike di ogni finestra 5m.

Lo strike ("Price To Beat") della finestra che apre a T = il tick Chainlink
btc/usd con timestamp == T (il confine, allineato al secondo). Polymarket
risolve su questo feed: https://data.chain.link/streams/btc-usd
"""
import asyncio, json, time, sys
from datetime import datetime, timezone
import websockets

RTDS = "wss://ws-live-data.polymarket.com"


def boundaries(t0, t1):
    """confini 5m (epoch s) in [t0, t1]."""
    first = (int(t0) // 300 + 1) * 300
    b = first
    out = []
    while b <= t1:
        out.append(b)
        b += 300
    return out


async def main(run_secs: float, out_path: str):
    ticks = []  # (ts_ms, value)
    t0 = time.time()
    sub = {"action": "subscribe",
           "subscriptions": [{"topic": "crypto_prices_chainlink", "type": "update"}]}
    async with websockets.connect(RTDS, ping_interval=5, max_size=2**23) as ws:
        await ws.send(json.dumps(sub))
        print(f"[{datetime.now(timezone.utc):%H:%M:%S}] sottoscritto chainlink btc/usd, raccolgo {run_secs:.0f}s")
        while time.time() - t0 < run_secs:
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=run_secs)
            except asyncio.TimeoutError:
                break
            try:
                msg = json.loads(raw)
            except Exception:
                continue
            if msg.get("topic") != "crypto_prices_chainlink":
                continue
            pl = msg.get("payload") or {}
            if str(pl.get("symbol", "")).lower() != "btc/usd":
                continue
            ts = pl.get("timestamp")
            val = pl.get("value")
            fav = pl.get("full_accuracy_value")
            if ts is None or val is None:
                continue
            ticks.append((int(ts), float(val), fav))

    # salva i tick grezzi
    with open(out_path, "w", encoding="utf-8") as fh:
        for ts, val, fav in ticks:
            fh.write(json.dumps({"timestamp": ts, "value": val,
                                 "full_accuracy_value": fav, "symbol": "btc/usd"}) + "\n")

    if not ticks:
        print("NESSUN tick chainlink ricevuto."); return
    ticks.sort()
    tmin, tmax = ticks[0][0] / 1000, ticks[-1][0] / 1000
    print(f"raccolti {len(ticks)} tick btc/usd "
          f"({datetime.fromtimestamp(tmin,tz=timezone.utc):%H:%M:%S} -> "
          f"{datetime.fromtimestamp(tmax,tz=timezone.utc):%H:%M:%S} UTC)")

    by_ts = {ts: (val, fav) for ts, val, fav in ticks}
    print("\n=== STRIKE per finestra (tick esatto al confine :00) ===")
    for b in boundaries(tmin, tmax):
        b_ms = b * 300 if False else b * 1000
        dt = datetime.fromtimestamp(b, tz=timezone.utc)
        loc = dt.astimezone()
        # tick esatto al confine, oppure primo tick >= confine
        exact = by_ts.get(b_ms)
        ge = next(((ts, v) for ts, v, _ in ticks if ts >= b_ms), None)
        slug = f"btc-updown-5m-{b}"
        if exact:
            v, fav = exact
            print(f"  {dt:%H:%M:%S} UTC / {loc:%H:%M} loc | {slug}")
            print(f"      STRIKE (tick @ :00 esatto) = {v:,.6f}   [full={fav}]")
        elif ge:
            ts, v = ge
            lag = (ts - b_ms) / 1000
            print(f"  {dt:%H:%M:%S} UTC | {slug}")
            print(f"      STRIKE (primo tick >= confine, +{lag:.0f}s) = {v:,.6f}")
        else:
            print(f"  {dt:%H:%M:%S} UTC | {slug} | nessun tick disponibile")


if __name__ == "__main__":
    secs = float(sys.argv[1]) if len(sys.argv) > 1 else 210
    out = sys.argv[2] if len(sys.argv) > 2 else "data-local/chainlink_btcusd.jsonl"
    asyncio.run(main(secs, out))
