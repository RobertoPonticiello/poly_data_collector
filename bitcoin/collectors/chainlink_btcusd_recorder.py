#!/usr/bin/env python3
"""
Continuous Chainlink BTC/USD recorder (Polymarket RTDS).

Why this exists
---------------
Polymarket resolves its BTC up/down & "above strike" markets on the Chainlink
BTC/USD data stream (https://data.chain.link/streams/btc-usd). The strike /
"Price To Beat" of a window that opens at time T is the Chainlink tick whose
timestamp == T (the feed pushes ~1 tick/sec, aligned to the second).

The per-window collectors (btc5m/15m/60m) exit & restart at every rollover, so
they have a multi-second reconnect gap at each :00 boundary and CANNOT capture
the exact boundary tick. This recorder stays connected continuously, so it
captures the tick at every boundary. The strike for any window = the tick at
its boundary in this log (which is also the close of the previous window).

Output: JSONL, one line per tick, daily-rotated (UTC):
    {"timestamp": <epoch_ms, second-aligned>, "value": <float>,
     "full_accuracy_value": "<int-string>", "symbol": "btc/usd",
     "recv_ts_ms": <epoch_ms when we received it>}

Read-only: subscribes to a public websocket, writes local files. Nothing else.
"""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import websockets
from websockets.exceptions import ConnectionClosed

RTDS_WS_URL = "wss://ws-live-data.polymarket.com"
TOPIC = "crypto_prices_chainlink"
SYMBOL = "btc/usd"
PING_INTERVAL = 5.0          # RTDS requires a ping every ~5s
IDLE_TIMEOUT = 30.0          # no msg for this long -> reconnect
BACKOFF_INITIAL = 1.0
BACKOFF_MAX = 60.0

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s chainlink-rec: %(message)s",
)
log = logging.getLogger("chainlink-rec")


class Recorder:
    def __init__(self, out_dir: Path, symbol: str):
        self.out_dir = out_dir
        self.symbol = symbol.lower()
        self.out_fp = None
        self.out_path: Path | None = None
        self.last_ts_written: int | None = None   # dedup same-second ticks
        self.n_written = 0

    def _rotate(self) -> None:
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        safe = self.symbol.replace("/", "")
        target = self.out_dir / f"chainlink_{safe}_{today}.jsonl"
        if self.out_path != target:
            if self.out_fp is not None:
                self.out_fp.close()
            self.out_path = target
            self.out_fp = open(target, "a", buffering=1, encoding="utf-8")
            log.info("Output file: %s", target)

    def write(self, ts_ms: int, value: float, fav, recv_ms: int) -> None:
        # one tick per distinct second-timestamp (the feed sometimes resends)
        if ts_ms == self.last_ts_written:
            return
        self._rotate()
        self.out_fp.write(json.dumps({
            "timestamp": ts_ms, "value": value,
            "full_accuracy_value": fav, "symbol": self.symbol,
            "recv_ts_ms": recv_ms,
        }, separators=(",", ":")) + "\n")
        self.last_ts_written = ts_ms
        self.n_written += 1


async def run(out_dir: Path, symbol: str, hours: float) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    rec = Recorder(out_dir, symbol)

    stop = asyncio.Event()
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)

    async def deadline():
        try:
            if hours > 0:
                await asyncio.sleep(hours * 3600)
                log.info("Deadline %.3gh reached. Stopping.", hours)
                stop.set()
            else:
                await stop.wait()   # forever until SIGINT/SIGTERM
        except asyncio.CancelledError:
            pass
    deadline_task = asyncio.create_task(deadline())

    backoff = BACKOFF_INITIAL
    last_log = 0.0
    while not stop.is_set():
        try:
            async with websockets.connect(
                RTDS_WS_URL, ping_interval=None, close_timeout=5, max_size=2**23,
            ) as ws:
                await ws.send(json.dumps({
                    "action": "subscribe",
                    "subscriptions": [{"topic": TOPIC, "type": "update"}],
                }))
                log.info("subscribed to %s (filtering %s client-side)", TOPIC, rec.symbol)

                async def pinger():
                    while True:
                        await asyncio.sleep(PING_INTERVAL)
                        try:
                            await ws.send("PING")
                        except Exception:
                            return
                ping_task = asyncio.create_task(pinger())
                backoff = BACKOFF_INITIAL  # connected → reset
                try:
                    while not stop.is_set():
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=IDLE_TIMEOUT)
                        except asyncio.TimeoutError:
                            log.warning("idle %.0fs, reconnecting", IDLE_TIMEOUT)
                            break
                        if raw in ("PONG", b"PONG"):
                            continue
                        try:
                            msg = json.loads(raw)
                        except Exception:
                            continue
                        if msg.get("topic") != TOPIC:
                            continue
                        pl = msg.get("payload") or {}
                        if str(pl.get("symbol", "")).lower() != rec.symbol:
                            continue
                        value = pl.get("value")
                        if value is None:
                            value = pl.get("full_accuracy_value")
                        ts_ms = pl.get("timestamp") or msg.get("timestamp")
                        if value is None or ts_ms is None:
                            continue
                        rec.write(int(ts_ms), float(value),
                                  pl.get("full_accuracy_value"), int(time.time() * 1000))
                        now = time.monotonic()
                        if now - last_log > 60:   # heartbeat log once a minute
                            log.info("alive: %d ticks written, last=%.2f @ %s",
                                     rec.n_written, float(value),
                                     datetime.fromtimestamp(int(ts_ms)/1000, tz=timezone.utc).strftime("%H:%M:%S"))
                            last_log = now
                finally:
                    ping_task.cancel()
                    with contextlib.suppress(Exception):
                        await ping_task
        except (ConnectionClosed, OSError, asyncio.TimeoutError) as e:
            log.warning("disconnected (%s). Reconnect in %.1fs", e, backoff)
        except Exception as e:
            log.exception("unexpected error: %s. Reconnect in %.1fs", e, backoff)
        if stop.is_set():
            break
        try:
            await asyncio.wait_for(stop.wait(), timeout=backoff)
        except asyncio.TimeoutError:
            pass
        backoff = min(BACKOFF_MAX, backoff * 2)

    deadline_task.cancel()
    with contextlib.suppress(Exception):
        await deadline_task
    if rec.out_fp is not None:
        rec.out_fp.close()
    log.info("Shutdown. Total ticks written: %d. Dir: %s", rec.n_written, out_dir)


def main() -> int:
    ap = argparse.ArgumentParser(description="Continuous Chainlink BTC/USD recorder (Polymarket RTDS)")
    ap.add_argument("--out", type=Path, default=Path("./data"), help="Output directory")
    ap.add_argument("--symbol", default=SYMBOL, help="Chainlink symbol (default btc/usd)")
    ap.add_argument("--hours", type=float, default=0.0, help="Run duration in hours (0 = forever)")
    args = ap.parse_args()
    try:
        asyncio.run(run(args.out, args.symbol, args.hours))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
