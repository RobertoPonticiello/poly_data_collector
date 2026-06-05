"""Command-line interface and orchestration.

Subcommands: discover, backfill, stream, news, features, status, run, demo.
READ-ONLY: every command only reads public market data and writes to the local DB.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import signal
import sys

from .app import App
from .config import Config, load_config
from .logging_setup import get_logger
from .util import utc_iso

log = get_logger("cli")


# ----------------------------------------------------------------- helpers
async def _sleep_or_stop(stop: asyncio.Event, timeout: float) -> None:
    try:
        await asyncio.wait_for(stop.wait(), timeout=timeout)
    except asyncio.TimeoutError:
        pass


def _print_header(title: str) -> None:
    print(f"\n{'=' * 70}\n{title}\n{'=' * 70}")


# ----------------------------------------------------------------- commands
async def cmd_discover(app: App, args) -> None:
    summary = await app.discovery.run()
    _print_header("DISCOVERY")
    print(json.dumps(summary, indent=2))


async def cmd_backfill(app: App, args) -> None:
    limit = args.limit if args.limit is not None else app.config.backfill.max_markets
    summary = await app.backfill.run(limit_markets=limit)
    _print_header("BACKFILL")
    print(json.dumps(summary, indent=2))


async def cmd_features(app: App, args) -> None:
    summary = await asyncio.to_thread(app.features.run)
    _print_header("FEATURES")
    print(json.dumps(summary, indent=2))


async def cmd_news(app: App, args) -> None:
    if not app.news:
        print("News disabled in config.")
        return
    summary = await app.news.run()
    _print_header("NEWS")
    print(json.dumps(summary, indent=2))


async def cmd_stream(app: App, args) -> None:
    stop = asyncio.Event()
    _install_signals(stop, app)
    task = asyncio.create_task(app.realtime.run())
    _print_header("STREAM (Ctrl-C to stop)")
    await stop.wait()
    app.realtime.stop()
    await task
    print("Realtime stats:", json.dumps(app.realtime.stats, indent=2))


def _fmt_dur(seconds: int | None) -> str:
    if seconds is None:
        return "not settled within window"
    if seconds < 3600:
        return f"{seconds // 60}m"
    return f"{seconds // 3600}h{(seconds % 3600) // 60:02d}m"


def _shock_chart(app: App, e: dict) -> None:
    series = app.db.price_series(e["token_id"], e["window_start_ts"], e["window_end_ts"])
    if not series:
        return
    print(f"\n  {e['question'] or e['slug']}")
    print("  Hourly price around trigger (h = hours relative to trigger):")
    trig = e["trigger_ts"]
    by_h: dict[int, float] = {}
    for p in series:
        by_h[round((p["ts"] - trig) / 3600)] = p["price"]
    for h in range(min(by_h), max(by_h) + 1):
        if h not in by_h:
            continue
        bar = "#" * int(round(by_h[h] * 40))
        mark = "  <== TRIGGER" if h == 0 else ""
        print(f"    h{h:+03d}  {by_h[h]:0.3f} |{bar:<40}|{mark}")


async def cmd_shocks(app: App, args) -> None:
    """Capture price dynamics around sudden, news-triggered moves and report each one."""
    _print_header("SHOCK CAPTURE — sudden news-triggered moves (±window at 1-min fidelity)")
    if args.max:
        app.config.shocks.max_events = args.max
    if args.discover:
        await app.discovery.run()
    result = await app.shocks.run()
    events = result["events"]
    if not events:
        print("No shocks detected. Try `--discover`, lower shocks.min_move, or widen "
              "shocks.slug_keywords in config.yaml.")
        return

    # Most recent first.
    events.sort(key=lambda e: -e["trigger_ts"])
    print(f"\nCaptured {len(events)} shock events "
          f"(±{app.config.shocks.window_hours}h at 1-min fidelity). "
          f"'majority' = time to cover 80% of the move.\n")

    # Per-market table answering: start price, end price, delta, time for most of the move.
    h = (f"  {'#':>2}  {'trigger (UTC)':16}  {'dir':4}  {'start':>6}  {'end':>6}  "
         f"{'Δ':>7}  {'80% move':>9}  {'full move':>9}  {'absorbed':>9}  {'trades':>6}  market")
    print(h)
    print("  " + "-" * (len(h) - 2))
    for i, e in enumerate(events, 1):
        print(
            f"  {i:>2}  {utc_iso(e['trigger_ts'])[:16]}  {e['direction'].upper():4}  "
            f"{e['p_move_start']:>6.3f}  {e['p_move_end']:>6.3f}  {e['d_price']:>+7.3f}  "
            f"{_fmt_dur(e['t_majority_seconds']):>9}  {_fmt_dur(e['move_seconds']):>9}  "
            f"{_fmt_dur(e['absorb_seconds']):>9}  {e['n_trades']:>6}  {(e['slug'] or '')[:40]}"
        )
    print("\n  start/end = price at the start/end of the steep move leg;  Δ = end − start.")
    print("  80% move  = time from trigger to cover 80% of Δ (most of the movement).")
    print("  full move = time to first reach the settled level;  absorbed = time to settle & stay.")
    print(f"\n  Stored in `shock_events`; full 1-min windows in `price_history` "
          f"(db: {app.config.db_path}).")

    if args.charts:
        for e in events:
            _shock_chart(app, e)


async def cmd_status(app: App, args) -> None:
    db = app.db
    counts = db.table_counts()
    last = db.last_update_times()
    _print_header("STATUS — table row counts")
    for t, c in counts.items():
        print(f"  {t:18s} {c:>12,d}")

    _print_header("STATUS — last update (UTC)")
    for t, ts in last.items():
        print(f"  {t:18s} {utc_iso(ts) or '—'}")

    markets = db.get_markets(only_with_tokens=False)
    active = sum(1 for m in markets if not m.get("closed"))
    closed = sum(1 for m in markets if m.get("closed"))
    _print_header("STATUS — tracked markets")
    print(f"  total={len(markets)}  active={active}  closed={closed}")
    top = sorted(markets, key=lambda m: (m.get("volume") or 0), reverse=True)[:8]
    for m in top:
        print(f"  [{'C' if m.get('closed') else 'A'}] vol={m.get('volume') or 0:>14,.0f}  "
              f"{(m.get('slug') or '')[:55]}")

    _print_header("STATUS — data quality")
    print(f"  duplicate trades (natural-key collisions): {db.duplicate_trade_count()}")
    # Price gaps on the tokens that actually HAVE price history (i.e. backfilled markets).
    step = app.config.backfill.price_fidelity_minutes * 60
    toks = db.execute(
        "SELECT token_id, COUNT(*) c FROM price_history GROUP BY token_id ORDER BY c DESC LIMIT 5"
    )
    flagged = 0
    for r in toks:
        gaps = db.price_gaps(r["token_id"], expected_step=step)
        if gaps:
            largest = max(g[2] for g in gaps)
            human = f"{largest // 3600}h" if largest >= 3600 else f"{largest // 60}m"
            print(f"  price gaps for {r['token_id'][:12]}..: {len(gaps)} "
                  f"(>{step * 3}s; largest {human})")
            flagged += 1
    if not toks:
        print("  no price history yet (run backfill)")
    elif flagged == 0:
        print(f"  no significant price-history gaps on {len(toks)} backfilled tokens checked")

    div = db.execute(
        "SELECT COUNT(*) AS c FROM features WHERE divergence_flag=1"
    )
    print(f"  divergence-flagged buckets: {div[0]['c']}")


# ----------------------------------------------------------------- run (orchestrate)
def _install_signals(stop: asyncio.Event, app: App) -> None:
    def _handler():
        if not stop.is_set():
            log.info("shutdown_signal")
            stop.set()
            app.realtime.stop()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _handler)
        except (NotImplementedError, RuntimeError):
            pass


async def cmd_run(app: App, args) -> None:
    cfg = app.config
    stop = asyncio.Event()
    _install_signals(stop, app)
    _print_header("RUN — orchestrating discovery + backfill + stream + news + features")

    # Initial pass so the stream has tokens to subscribe to.
    await app.discovery.run()
    await app.backfill.run(limit_markets=cfg.backfill.max_markets)
    if app.news:
        await app.news.run()
    await asyncio.to_thread(app.features.run)

    rt = {"task": None, "tokens": set()}

    def start_rt():
        tokens = app.db.get_tracked_token_ids()
        rt["tokens"] = set(tokens)
        rt["task"] = asyncio.create_task(app.realtime.run(tokens))

    start_rt()

    async def periodic_discovery():
        while not stop.is_set():
            await _sleep_or_stop(stop, cfg.schedule.discovery_interval_seconds)
            if stop.is_set():
                break
            await app.discovery.run()
            await app.backfill.run(limit_markets=cfg.backfill.max_markets)
            new_tokens = set(app.db.get_tracked_token_ids())
            if new_tokens != rt["tokens"]:
                log.info("ws_refresh", old=len(rt["tokens"]), new=len(new_tokens))
                app.realtime.stop()
                if rt["task"]:
                    await rt["task"]
                start_rt()

    async def periodic_news():
        while not stop.is_set():
            await _sleep_or_stop(stop, cfg.schedule.news_interval_seconds)
            if stop.is_set() or not app.news:
                break
            await app.news.run()

    async def periodic_features():
        while not stop.is_set():
            await _sleep_or_stop(stop, cfg.schedule.features_interval_seconds)
            if stop.is_set():
                break
            await asyncio.to_thread(app.features.run)

    periodics = [
        asyncio.create_task(periodic_discovery()),
        asyncio.create_task(periodic_features()),
    ]
    if app.news:
        periodics.append(asyncio.create_task(periodic_news()))

    await stop.wait()
    log.info("run_shutting_down")
    app.realtime.stop()
    for t in periodics:
        t.cancel()
    if rt["task"]:
        await rt["task"]
    await asyncio.gather(*periodics, return_exceptions=True)
    print("Realtime stats:", json.dumps(app.realtime.stats, indent=2))


# ----------------------------------------------------------------- demo
async def cmd_demo(app: App, args) -> None:
    """End-to-end US-Iran demo: discover -> backfill -> features -> news -> report."""
    cfg = app.config
    _print_header("DEMO — US–Iran / Middle East markets")
    await app.discovery.run()
    n = args.limit or 6
    summary = await app.backfill.run(limit_markets=n)
    print("Backfill:", json.dumps(summary, indent=2))
    if app.news:
        await app.news.run()

    db = app.db
    # Choose a market that actually has BOTH price history (=> open; resolved markets serve
    # none) AND trades AND aligned news, so the report shows every layer. Fall back to
    # most-traded if nothing has all three.
    rows = db.execute(
        """
        SELECT m.condition_id, m.slug, m.question, m.token_id_yes, m.token_id_no,
               m.volume, m.closed,
               (SELECT COUNT(*) FROM price_history p WHERE p.token_id=m.token_id_yes) AS ph,
               (SELECT COUNT(*) FROM trades t WHERE t.condition_id=m.condition_id) AS tr,
               (SELECT COUNT(*) FROM news n WHERE n.market_condition_id=m.condition_id) AS nw
        FROM markets m
        WHERE m.token_id_yes IS NOT NULL
          AND EXISTS (SELECT 1 FROM price_history p WHERE p.token_id=m.token_id_yes)
          AND EXISTS (SELECT 1 FROM trades t WHERE t.condition_id=m.condition_id)
        ORDER BY (nw > 0) DESC, tr DESC, m.volume DESC
        LIMIT 1
        """
    )
    if not rows:
        # Fallback: most-traded market regardless of price-history availability.
        rows = db.execute(
            """
            SELECT m.condition_id, m.slug, m.question, m.token_id_yes, m.token_id_no,
                   m.volume, m.closed,
                   (SELECT COUNT(*) FROM price_history p WHERE p.token_id=m.token_id_yes) AS ph,
                   (SELECT COUNT(*) FROM trades t WHERE t.condition_id=m.condition_id) AS tr
            FROM markets m
            WHERE m.token_id_yes IS NOT NULL
            ORDER BY tr DESC, m.volume DESC LIMIT 1
            """
        )
    if not rows:
        print("No markets found for demo.")
        return
    mk = rows[0]
    tok = mk["token_id_yes"]
    _print_header(f"DEMO MARKET: {mk['question']}")
    print(f"  slug={mk['slug']}  closed={bool(mk['closed'])}  volume={mk['volume']:,.0f}")
    print(f"  condition_id={mk['condition_id']}")
    print(f"  YES token={tok}")
    print(f"  price_history points={mk['ph']}   trades={mk['tr']}")

    _print_header("Price history (YES) — first/last 5 points")
    ph = db.execute(
        "SELECT ts, price FROM price_history WHERE token_id=? ORDER BY ts", (tok,)
    )
    for r in ph[:5] + (["..."] if len(ph) > 10 else []) + ph[-5:]:
        if r == "...":
            print("  ...")
        else:
            print(f"  {utc_iso(r['ts'])}  {r['price']:.4f}")

    _print_header("Per-minute volume buckets (YES) — top 10 by volume")
    vb = db.execute(
        "SELECT bucket_start_ts, volume, notional, trade_count, buy_size, sell_size, vwap "
        "FROM volume_buckets WHERE token_id=? AND bucket_seconds=60 "
        "ORDER BY volume DESC LIMIT 10", (tok,)
    )
    for r in vb:
        print(f"  {utc_iso(r['bucket_start_ts'])}  vol={r['volume']:>10.1f}  "
              f"trades={r['trade_count']:>4}  buy={r['buy_size']:>9.1f}  "
              f"sell={r['sell_size']:>9.1f}  vwap={(r['vwap'] or 0):.3f}")

    _print_header("Volume z-score / divergence features (YES, 60s) — top z-scores")
    fr = db.execute(
        "SELECT bucket_start_ts, volume, vol_zscore, price_change, divergence_flag "
        "FROM features WHERE token_id=? AND bucket_seconds=60 "
        "ORDER BY vol_zscore DESC LIMIT 10", (tok,)
    )
    for r in fr:
        flag = "  <-- DIVERGENCE" if r["divergence_flag"] else ""
        pc = r["price_change"] if r["price_change"] is not None else 0.0
        print(f"  {utc_iso(r['bucket_start_ts'])}  z={r['vol_zscore']:>6.2f}  "
              f"vol={r['volume']:>9.1f}  Δprice={pc:+.4f}{flag}")
    ndiv = db.execute(
        "SELECT COUNT(*) AS c FROM features WHERE token_id=? AND divergence_flag=1", (tok,)
    )[0]["c"]
    print(f"  total divergence-flagged buckets for this token: {ndiv}")

    _print_header("Aligned news (most recent 12 around this market)")
    news = db.execute(
        "SELECT published_ts, domain, title FROM news WHERE market_condition_id=? "
        "ORDER BY published_ts DESC LIMIT 12", (mk["condition_id"],)
    )
    if not news:
        print("  (no news rows — GDELT may be rate-limited or keywords too narrow)")
    for r in news:
        title = (r["title"] or "")[:70]
        print(f"  {utc_iso(r['published_ts'])}  [{r['domain']}]  {title}")

    _print_header("How to eyeball 'news vs price move'")
    print("  Compare the timestamps of the high-z-score / divergence buckets above with the")
    print("  news publish times. A volume spike (high z) with little price change that PRECEDES")
    print("  a later news article + price move is the 'informed flow ahead of public' pattern.")
    print("\n  Query the DB directly, e.g.:")
    print(f"    sqlite3 {app.config.db_path} \\")
    print(f"      \"SELECT ts,price FROM price_history WHERE token_id='{tok[:16]}...' ORDER BY ts;\"")


# ----------------------------------------------------------------- entry
COMMANDS = {
    "discover": cmd_discover,
    "backfill": cmd_backfill,
    "features": cmd_features,
    "news": cmd_news,
    "stream": cmd_stream,
    "status": cmd_status,
    "shocks": cmd_shocks,
    "run": cmd_run,
    "demo": cmd_demo,
}


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="polymkt", description=__doc__)
    p.add_argument("-c", "--config", default="config.yaml", help="Path to config.yaml")
    p.add_argument("--db", default=None, help="Override db_path from config")
    p.add_argument("--log-level", default=None, help="Override log level (DEBUG/INFO/...)")
    sub = p.add_subparsers(dest="command", required=True)
    for name in COMMANDS:
        sp = sub.add_parser(name, help=f"{name} command")
        if name in ("backfill", "demo"):
            sp.add_argument("--limit", type=int, default=None,
                            help="Limit number of markets (by volume)")
        if name == "shocks":
            sp.add_argument("--discover", action="store_true",
                            help="Run discovery first (picks up new conflict markets)")
            sp.add_argument("--max", type=int, default=None,
                            help="Max shock events to capture (overrides config)")
            sp.add_argument("--charts", action="store_true",
                            help="Also print an hourly price chart per event")
    return p


async def _amain(args) -> int:
    try:
        config: Config = load_config(args.config)
    except FileNotFoundError as e:
        print(str(e), file=sys.stderr)
        return 2
    if args.db:
        config.db_path = args.db
    if args.log_level:
        config.log_level = args.log_level
    app = App(config)
    try:
        await COMMANDS[args.command](app, args)
    finally:
        await app.aclose()
    return 0


def main() -> None:
    args = build_parser().parse_args()
    try:
        rc = asyncio.run(_amain(args))
    except KeyboardInterrupt:
        rc = 130
    sys.exit(rc)


if __name__ == "__main__":
    main()
