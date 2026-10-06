#!/usr/bin/env python3
"""
Estrae lo strike ("Price To Beat") di ogni finestra dal log del recorder Chainlink.

Lo strike della finestra che apre all'istante T = il tick Chainlink btc/usd con
timestamp == T. Il recorder gira in continuo, quindi il tick al confine c'è
sempre. (È anche la chiusura della finestra precedente.)

Uso:
    python3 extract_strikes.py <chainlink_*.jsonl> [...]  [--window-sec 300]
                                                          [--csv strikes.csv]

Default: --window-sec 300 (finestre 5m). Usa 900 per 15m, 3600 per 60m.
"""
from __future__ import annotations

import argparse
import csv as csvmod
import json
import sys
from datetime import datetime, timezone


def load_ticks(paths: list[str]) -> dict[int, tuple[float, str]]:
    """timestamp_ms -> (value, full_accuracy_value). Ultimo vince in caso di dup."""
    ticks: dict[int, tuple[float, str]] = {}
    for p in paths:
        with open(p, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                r = json.loads(line)
                ts = r.get("timestamp")
                v = r.get("value")
                if ts is None or v is None:
                    continue
                ticks[int(ts)] = (float(v), r.get("full_accuracy_value"))
    return ticks


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("files", nargs="+", help="file JSONL del recorder chainlink")
    ap.add_argument("--window-sec", type=int, default=300,
                    help="durata finestra in secondi (300=5m, 900=15m, 3600=60m)")
    ap.add_argument("--slug-prefix", default=None,
                    help="prefisso slug (default dedotto: btc-updown-<Nm>)")
    ap.add_argument("--csv", default=None, help="scrivi anche un CSV")
    args = ap.parse_args()

    w = args.window_sec
    prefix = args.slug_prefix or {
        300: "btc-updown-5m", 900: "btc-updown-15m", 3600: "btc-updown-60m",
    }.get(w, f"window-{w}s")

    ticks = load_ticks(args.files)
    if not ticks:
        print("Nessun tick nei file forniti.")
        return 1

    tmin, tmax = min(ticks), max(ticks)
    # confini allineati a w dentro l'intervallo coperto
    first_b = ((tmin // 1000) // w + 1) * w
    last_b = (tmax // 1000) // w * w

    rows = []
    b = first_b
    while b <= last_b:
        b_ms = b * 1000
        exact = ticks.get(b_ms)
        if exact is not None:
            v, fav = exact
            src = "exact@:00"
        else:
            # fallback: primo tick >= confine entro 5s
            cand = [t for t in ticks if 0 <= t - b_ms <= 5000]
            if cand:
                t = min(cand)
                v, fav = ticks[t]
                src = f"+{(t-b_ms)//1000}s"
            else:
                v, fav, src = None, None, "MISSING"
        rows.append((b, b_ms, v, fav, src))
        b += w

    dtfmt = "%Y-%m-%d %H:%M:%S"
    print(f"Finestre {w}s — {len(rows)} strike "
          f"({datetime.fromtimestamp(first_b,tz=timezone.utc):{dtfmt}} -> "
          f"{datetime.fromtimestamp(last_b,tz=timezone.utc):{dtfmt}} UTC)\n")
    print(f"{'window_start UTC':>19} | {'slug':<28} | {'STRIKE':>14} | src")
    print("-" * 78)
    for b, b_ms, v, fav, src in rows:
        dt = datetime.fromtimestamp(b, tz=timezone.utc)
        slug = f"{prefix}-{b}"
        vs = f"{v:,.2f}" if v is not None else "—"
        print(f"{dt:{dtfmt}} | {slug:<28} | {vs:>14} | {src}")

    if args.csv:
        with open(args.csv, "w", newline="", encoding="utf-8") as fh:
            wr = csvmod.writer(fh)
            wr.writerow(["window_start_unix", "window_start_utc", "slug",
                         "strike", "strike_full_accuracy", "source"])
            for b, b_ms, v, fav, src in rows:
                dt = datetime.fromtimestamp(b, tz=timezone.utc).isoformat()
                wr.writerow([b, dt, f"{prefix}-{b}", v, fav, src])
        print(f"\nCSV scritto: {args.csv}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
