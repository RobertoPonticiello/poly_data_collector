#!/usr/bin/env python3
"""
Visualizzatore grafico dei dati BTC di Polymarket.

Riconosce da solo il tipo di file:
  - COLLECTOR (btc5m/15m/60m): grafico a 2 pannelli
        in alto  -> prezzo BTC nel tempo + linea dello strike (Price To Beat)
        in basso -> probabilità implicita del mercato (YES/NO mid, 0-100%)
  - RECORDER Chainlink (btc/usd): prezzo BTC/USD nel tempo
        con --window-sec disegna le linee verticali ai confini di finestra.

Uso:
    python3 plot_btc.py <file.jsonl> [--window SLUG|UNIX] [--strike 61277.76]
                        [--out plot.png] [--show] [--window-sec 300]

Esempi:
    python3 plot_btc.py ../data/samples/btc5m_2026-06-09_1530UTC.jsonl --show
    python3 plot_btc.py ../data/chainlink/chainlink_btcusd_2026-06-09.jsonl --window-sec 300
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

try:
    import zoneinfo
    TZ = zoneinfo.ZoneInfo("Europe/Rome")
except Exception:  # pragma: no cover
    TZ = timezone.utc


def load(path: Path) -> list[dict]:
    rows = []
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                try:
                    rows.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
    return rows


def is_recorder(rows: list[dict]) -> bool:
    """Il file del recorder ha {symbol,value,timestamp} e NON ha market_slug."""
    r = rows[0]
    return "market_slug" not in r and "value" in r and "symbol" in r


def to_local(ts_ms: float):
    return datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).astimezone(TZ)


def downsample(df, max_points: int):
    if len(df) <= max_points:
        return df
    step = len(df) // max_points + 1
    return df.iloc[::step]


def default_chainlink_dir(file_path: Path) -> Path | None:
    """Trova la cartella dei log del recorder Chainlink, da percorsi tipici."""
    candidates = [
        file_path.parent.parent / "chainlink",   # data/<x>/file -> data/chainlink
        file_path.parent / "chainlink",
        Path("data/chainlink"),
        Path(__file__).resolve().parent.parent / "data" / "chainlink",  # bitcoin/data/chainlink
    ]
    for c in candidates:
        if c.is_dir() and any(c.glob("chainlink_btcusd_*.jsonl")):
            return c
    return None


def resolve_strike(window_start_ms: int, chainlink_dir: Path | None, tol_ms: int = 2000):
    """Strike esatto = tick Chainlink al confine della finestra (timestamp == window_start).
    Ritorna (valore, descrizione) oppure (None, None) se il recorder non copre la finestra."""
    if window_start_ms is None or not chainlink_dir:
        return None, None
    target_date = datetime.fromtimestamp(window_start_ms / 1000, tz=timezone.utc).date().isoformat()
    files = sorted(Path(chainlink_dir).glob("chainlink_btcusd_*.jsonl"))
    files = [f for f in files if target_date in f.name] or files
    nearest = None  # (abs_dist, value, signed_dist)
    for f in files:
        for line in open(f, encoding="utf-8"):
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
            except json.JSONDecodeError:
                continue
            if str(r.get("symbol", "btc/usd")).lower() != "btc/usd":
                continue
            ts, v = r.get("timestamp"), r.get("value")
            if ts is None or v is None:
                continue
            if ts == window_start_ms:
                return float(v), "Chainlink @ confine (esatto)"
            dist = abs(ts - window_start_ms)
            if dist <= tol_ms and (nearest is None or dist < nearest[0]):
                nearest = (dist, float(v), ts - window_start_ms)
    if nearest:
        return nearest[1], f"Chainlink @ confine ({nearest[2] / 1000:+.0f}s)"
    return None, None


def latest_collector_file() -> Path | None:
    """Il file di collector più recente sotto bitcoin/data/ (per modifica)."""
    base = Path(__file__).resolve().parent.parent / "data"
    files = [p for sub in ("btc5m", "btc15m", "btc60m", "samples")
             for p in (base / sub).glob("*.jsonl")] if base.is_dir() else []
    return max(files, key=lambda p: p.stat().st_mtime) if files else None


# ---------------------------------------------------------------------------
# COLLECTOR (finestra up/down): 2 pannelli
# ---------------------------------------------------------------------------
def plot_collector(rows, args, out_path):
    import pandas as pd

    df = pd.DataFrame(rows)
    if "market_slug" not in df:
        print("File non riconosciuto come collector."); return 1

    # scegli la finestra
    slugs = df["market_slug"].dropna().unique().tolist()
    if args.window:
        slugs = [s for s in slugs if args.window in str(s)]
        if not slugs:
            print(f"Nessuna finestra contiene '{args.window}'. Disponibili: {df['market_slug'].unique()[:5]}")
            return 1
    if len(slugs) == 1:
        slug = slugs[0]
    else:
        # default: la finestra PIÙ RECENTE tra quelle "complete" (almeno 30% dei record
        # della finestra più popolosa), così si evita la coda parziale in corso.
        counts = df[df["market_slug"].isin(slugs)]["market_slug"].value_counts()
        healthy = list(counts[counts >= 0.3 * counts.max()].index)

        def wstart(s):
            sub = df[df["market_slug"] == s]["window_start_ms"].dropna()
            return int(sub.iloc[0]) if len(sub) else 0
        slug = max(healthy, key=wstart)
    d = df[df["market_slug"] == slug].copy()

    # tempo
    d["t"] = pd.to_datetime(d["timestamp_utc"], utc=True, errors="coerce")
    d = d.dropna(subset=["t"]).sort_values("t")
    d["t_local"] = d["t"].dt.tz_convert(TZ)

    # prezzo BTC: preferisci chainlink, fallback coinbase/bybit; forward-fill
    for c in ["btc_price", "btc_price_coinbase", "btc_price_bybit", "yes_mid", "no_mid", "target_price"]:
        if c not in d:
            d[c] = None
    d["btc"] = d["btc_price"].combine_first(d["btc_price_coinbase"]).combine_first(d["btc_price_bybit"])
    d["btc"] = pd.to_numeric(d["btc"], errors="coerce").ffill()
    d["yes_mid"] = pd.to_numeric(d["yes_mid"], errors="coerce").ffill()
    d["no_mid"] = pd.to_numeric(d["no_mid"], errors="coerce").ffill()

    # confine della finestra (per la risoluzione automatica dello strike)
    ws_ms = None
    if "window_start_ms" in d and d["window_start_ms"].notna().any():
        ws_ms = int(pd.to_numeric(d["window_start_ms"], errors="coerce").dropna().iloc[0])
    else:
        try:  # ricava da slug ...-<unix>
            ws_ms = int(str(slug).rsplit("-", 1)[1]) * 1000
        except (ValueError, IndexError):
            ws_ms = None

    # strike, in ordine di preferenza:
    #   1) --strike manuale  2) tick Chainlink esatto dal recorder  3) target_price inline (best-effort)
    tgt_series = pd.to_numeric(d["target_price"], errors="coerce").dropna()
    inline_target = float(tgt_series.iloc[-1]) if len(tgt_series) else None
    if args.strike is not None:
        strike, strike_label = args.strike, "strike (manuale)"
    else:
        chdir = args.chainlink_dir or default_chainlink_dir(args.file)
        strike, how = resolve_strike(ws_ms, chdir)
        if strike is not None:
            strike_label = how
        else:
            strike, strike_label = inline_target, "target_price (collector, best-effort)"
            if inline_target is not None:
                print("⚠️  strike esatto non disponibile nel recorder per questa finestra; "
                      "uso il target_price best-effort del collector.")

    # esito
    outcome = ""
    if strike is not None and d["btc"].notna().any():
        last_btc = d["btc"].dropna().iloc[-1]
        delta = last_btc - strike
        outcome = f"  ->  UP (Δ {delta:+,.2f})" if delta >= 0 else f"  ->  DOWN (Δ {delta:+,.2f})"

    n_window = len(d)
    d = downsample(d, args.max_points)
    has_book = d["yes_mid"].notna().any() or d["no_mid"].notna().any()

    import matplotlib.pyplot as plt
    import matplotlib.dates as mdates

    # 2 pannelli se c'è il book del mercato, altrimenti solo il prezzo BTC
    if has_book:
        fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(13, 8), sharex=True,
                                       gridspec_kw={"height_ratios": [2, 1]})
    else:
        fig, ax1 = plt.subplots(figsize=(13, 6))
        ax2 = None

    # --- pannello 1: BTC vs strike ---
    ax1.plot(d["t_local"], d["btc"], color="#f7931a", lw=1.3, label="BTC price")
    if strike is not None:
        ax1.axhline(strike, color="#333", ls="--", lw=1.2, label=f"{strike_label}: {strike:,.2f}")
        ax1.fill_between(d["t_local"], d["btc"], strike, where=d["btc"] >= strike,
                         color="#26a65b", alpha=0.12, interpolate=True)
        ax1.fill_between(d["t_local"], d["btc"], strike, where=d["btc"] < strike,
                         color="#e74c3c", alpha=0.12, interpolate=True)
    ax1.set_ylabel("BTC / USD")
    ax1.legend(loc="upper left", fontsize=9)
    ax1.grid(True, alpha=0.25)

    # --- pannello 2: probabilità implicita del mercato ---
    if ax2 is not None:
        if d["yes_mid"].notna().any():
            ax2.plot(d["t_local"], d["yes_mid"] * 100, color="#26a65b", lw=1.2, label="YES (mid)")
        if d["no_mid"].notna().any():
            ax2.plot(d["t_local"], d["no_mid"] * 100, color="#e74c3c", lw=1.0, alpha=0.8, label="NO (mid)")
        ax2.axhline(50, color="#999", ls=":", lw=0.8)
        ax2.set_ylim(0, 100)
        ax2.set_ylabel("Prob. mercato (%)")
        ax2.legend(loc="upper left", fontsize=9)
        ax2.grid(True, alpha=0.25)
        bottom = ax2
    else:
        ax1.text(0.5, 0.02, "order book del mercato non disponibile per questa finestra",
                 transform=ax1.transAxes, ha="center", va="bottom", fontsize=9,
                 color="#b00", style="italic")
        bottom = ax1
    bottom.set_xlabel(f"ora locale ({TZ.key if hasattr(TZ, 'key') else 'UTC'})")
    bottom.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M:%S", tz=TZ))

    w0 = to_local(d["window_start_ms"].dropna().iloc[0]) if "window_start_ms" in d and d["window_start_ms"].notna().any() else d["t_local"].iloc[0]
    fig.suptitle(f"{slug}\n{w0:%Y-%m-%d %H:%M} ora locale · {n_window:,} record{outcome}",
                 fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.96])
    return _finish(fig, args, out_path)


# ---------------------------------------------------------------------------
# RECORDER Chainlink: 1 pannello
# ---------------------------------------------------------------------------
def plot_recorder(rows, args, out_path):
    import pandas as pd
    import matplotlib.pyplot as plt
    import matplotlib.dates as mdates

    df = pd.DataFrame(rows)
    df = df[df.get("symbol", "btc/usd").astype(str).str.lower() == "btc/usd"] if "symbol" in df else df
    df["t_local"] = pd.to_datetime(df["timestamp"], unit="ms", utc=True).dt.tz_convert(TZ)
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df = df.dropna(subset=["value"]).sort_values("t_local")
    df = downsample(df, args.max_points)

    fig, ax = plt.subplots(figsize=(13, 6))
    ax.plot(df["t_local"], df["value"], color="#f7931a", lw=1.0)

    if args.window_sec:
        # linee verticali ai confini di finestra :00 e marcatura strike
        t0 = df["t_local"].iloc[0].timestamp()
        t1 = df["t_local"].iloc[-1].timestamp()
        b = (int(t0) // args.window_sec + 1) * args.window_sec
        first = True
        while b <= t1:
            bt = datetime.fromtimestamp(b, tz=TZ)
            ax.axvline(bt, color="#3498db", ls="--", lw=0.7, alpha=0.6,
                       label="confine finestra" if first else None)
            first = False
            b += args.window_sec

    ax.set_ylabel("BTC / USD (Chainlink)")
    ax.set_xlabel(f"ora locale ({TZ.key if hasattr(TZ,'key') else 'UTC'})")
    ax.grid(True, alpha=0.25)
    if args.window_sec:
        ax.legend(loc="upper left", fontsize=9)
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M:%S", tz=TZ))
    span = f"{df['t_local'].iloc[0]:%H:%M:%S} → {df['t_local'].iloc[-1]:%H:%M:%S}"
    fig.suptitle(f"Chainlink BTC/USD · {len(df)} tick · {span} ora locale",
                 fontsize=12, fontweight="bold")
    fig.tight_layout()
    return _finish(fig, args, out_path)


def _finish(fig, args, out_path):
    import matplotlib.pyplot as plt
    if args.show:
        plt.show()
        return 0
    fig.savefig(out_path, dpi=130)
    print(f"grafico salvato: {out_path}")
    if args.open:
        import shutil, subprocess
        opener = next((o for o in ("xdg-open", "open") if shutil.which(o)), None)
        if opener:
            subprocess.Popen([opener, str(out_path)],
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            print(f"apro {out_path} ...")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="Visualizzatore grafico dati BTC Polymarket")
    ap.add_argument("file", type=Path, nargs="?",
                    help="file JSONL (collector o recorder). Se omesso usa l'ultimo dataset in bitcoin/data/")
    ap.add_argument("--window", help="(collector) slug o window_start_unix da plottare")
    ap.add_argument("--strike", type=float, help="override manuale dello strike (di norma non serve: è automatico)")
    ap.add_argument("--chainlink-dir", type=Path, help="cartella dei log del recorder (default: autodetect)")
    ap.add_argument("--window-sec", type=int, help="(recorder) disegna confini di finestra ogni N secondi")
    ap.add_argument("--out", type=Path, help="file PNG di output (default: accanto all'input)")
    ap.add_argument("--show", action="store_true", help="apri finestra interattiva invece di salvare")
    ap.add_argument("--open", action="store_true", help="apri il PNG salvato col visualizzatore di sistema")
    ap.add_argument("--max-points", type=int, default=6000, help="downsampling per il plot (default 6000)")
    args = ap.parse_args()

    # nessun file -> usa l'ultimo dataset raccolto (facilissimo da consultare)
    if args.file is None:
        args.file = latest_collector_file()
        if args.file is None:
            print("Nessun file passato e nessun dataset trovato in bitcoin/data/."); return 1
        print(f"(nessun file indicato → uso l'ultimo: {args.file})")

    # backend: Agg se salviamo su file
    import matplotlib
    if not args.show:
        matplotlib.use("Agg")

    if not args.file.exists():
        print(f"File non trovato: {args.file}"); return 1
    rows = load(args.file)
    if not rows:
        print("File vuoto."); return 1

    out_path = args.out or args.file.with_suffix(".png")
    if is_recorder(rows):
        return plot_recorder(rows, args, out_path)
    return plot_collector(rows, args, out_path)


if __name__ == "__main__":
    sys.exit(main())
