#!/usr/bin/env python3
"""
Visualizzatore leggibile per i dataset del collector BTC 5m (Polymarket up/down).

Uso:
    python3 view_btc5m.py <file.jsonl> [--window <slug|window_start_unix>]

Senza --window mostra l'elenco delle finestre (scommesse) presenti nel file e
poi il dettaglio dell'ultima. Con --window analizza solo quella scommessa.

Per ogni scommessa stampa:
  - slug, finestra in UTC e in ora locale (Europe/Rome), TARGET PRICE
  - quanti record per tipo di evento
  - una timeline campionata: BTC (Chainlink) vs target, e i prezzi YES/NO del book
"""
from __future__ import annotations

import argparse
import json
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone

try:
    import zoneinfo
    ROME = zoneinfo.ZoneInfo("Europe/Rome")
except Exception:  # pragma: no cover
    ROME = timezone.utc


def load(path: str) -> list[dict]:
    rows = []
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def fmt_ts(ms: int | None) -> str:
    if not ms:
        return "?"
    dt = datetime.fromtimestamp(ms / 1000, tz=timezone.utc).astimezone(ROME)
    return dt.strftime("%H:%M:%S")


def window_label(ws_ms: int | None, we_ms: int | None) -> str:
    if not ws_ms:
        return "?"
    u0 = datetime.fromtimestamp(ws_ms / 1000, tz=timezone.utc)
    u1 = datetime.fromtimestamp((we_ms or ws_ms) / 1000, tz=timezone.utc)
    r0 = u0.astimezone(ROME)
    r1 = u1.astimezone(ROME)
    return (f"{u0:%H:%M}-{u1:%H:%M} UTC  |  "
            f"{r0:%H:%M}-{r1:%H:%M} ora locale (Europe/Rome)")


def target_of(rows: list[dict]) -> float | None:
    for r in rows:
        if r.get("target_price") is not None:
            return r["target_price"]
    return None


def latest_btc(r: dict) -> float | None:
    for k in ("btc_price", "btc_price_coinbase", "btc_price_bybit"):
        if r.get(k) is not None:
            return r[k]
    return None


def show_window(slug: str, rows: list[dict], every: int = 15) -> None:
    rows = sorted(rows, key=lambda r: r.get("timestamp_utc", ""))
    ws = next((r.get("window_start_ms") for r in rows if r.get("window_start_ms")), None)
    we = next((r.get("window_end_ms") for r in rows if r.get("window_end_ms")), None)
    target = target_of(rows)
    src = Counter(r.get("event_source") for r in rows)

    print("=" * 78)
    print(f"SCOMMESSA: {slug}")
    print(f"Finestra : {window_label(ws, we)}")
    if target is not None:
        print(f"\n  >>> TARGET PRICE (Price To Beat): {target:,.2f}  <<<\n")
    else:
        print("\n  >>> TARGET PRICE: non ancora bloccato in questi dati <<<\n")
    print(f"Record   : {len(rows)}  | per evento: " +
          ", ".join(f"{k}={v}" for k, v in src.most_common()))
    print("-" * 78)

    # Timeline: campiona ~1 riga ogni N secondi, mostrando l'ultimo stato noto.
    print(f"{'ora loc':>9} | {'BTC':>11} | {'Δ vs target':>12} | "
          f"{'YES mid':>8} | {'NO mid':>8} | evento")
    print("-" * 78)
    last_yes = last_no = None
    last_emit_s = 0
    target_shown = False
    for r in rows:
        btc = latest_btc(r)
        if r.get("yes_mid") is not None:
            last_yes = r["yes_mid"]
        if r.get("no_mid") is not None:
            last_no = r["no_mid"]
        try:
            t_s = datetime.fromisoformat(r["timestamp_utc"].replace("Z", "+00:00")).timestamp()
        except Exception:
            continue
        # un campione ogni ~`every` secondi; mostra sempre il rollover e il
        # PRIMO record in cui compare il target (l'istante di lock)
        is_lock = r.get("target_price") is not None and not target_shown
        if is_lock:
            target_shown = True
        is_key = r.get("event_source") == "market_rollover" or is_lock
        if not is_key and (t_s - last_emit_s) < every:
            continue
        last_emit_s = t_s
        ts_ms = int(t_s * 1000)
        btc_str = f"{btc:,.2f}" if btc is not None else "—"
        delta = f"{btc - target:+,.2f}" if (btc is not None and target is not None) else "—"
        yes_str = f"{last_yes:.3f}" if last_yes is not None else "—"
        no_str = f"{last_no:.3f}" if last_no is not None else "—"
        print(f"{fmt_ts(ts_ms):>9} | {btc_str:>11} | {delta:>12} | "
              f"{yes_str:>8} | {no_str:>8} | {r.get('event_source')}")
    print("=" * 78)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("file")
    ap.add_argument("--window", help="slug o window_start_unix da analizzare")
    ap.add_argument("--every", type=int, default=15,
                    help="intervallo di campionamento timeline in secondi (default 15)")
    args = ap.parse_args()

    rows = load(args.file)
    if not rows:
        print("File vuoto.")
        return 1

    by_slug: dict[str, list[dict]] = defaultdict(list)
    for r in rows:
        by_slug[r.get("market_slug", "?")].append(r)

    print(f"\nFile: {args.file}  ({len(rows)} record, {len(by_slug)} scommesse)\n")
    print("Scommesse presenti:")
    for slug, rs in by_slug.items():
        t = target_of(rs)
        tstr = f"target={t:,.2f}" if t is not None else "target=n/d"
        print(f"  - {slug}  ({len(rs)} record, {tstr})")
    print()

    if args.window:
        match = [s for s in by_slug if args.window in s]
        if not match:
            print(f"Nessuna scommessa contiene '{args.window}'.")
            return 1
        for s in match:
            show_window(s, by_slug[s], every=args.every)
    else:
        # dettaglio dell'ultima scommessa (per window_start)
        last = max(by_slug, key=lambda s: max(
            (r.get("window_start_ms") or 0) for r in by_slug[s]))
        show_window(last, by_slug[last], every=args.every)
    return 0


if __name__ == "__main__":
    sys.exit(main())
