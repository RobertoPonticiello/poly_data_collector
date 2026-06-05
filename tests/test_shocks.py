"""Shock detection (steepest move) and absorption measurement."""

from __future__ import annotations

from polymkt_collector.shocks import measure_shock, steepest_move


def _series(values, step=60, t0=1_000_000):
    return [{"t": t0 + i * step, "p": float(v)} for i, v in enumerate(values)]


def test_steepest_move_detects_jump():
    # flat at 0.2, then a jump to 0.8
    hist = _series([0.2] * 10 + [0.8] * 10)
    mv = steepest_move(hist, window_s=6 * 3600)
    assert round(mv["d_price"], 3) == 0.6
    assert mv["p_start"] == 0.2
    assert mv["p_end"] == 0.8


def test_steepest_move_respects_window():
    # gradual climb 0->1 over 100 minutes; within a 10-min window the max move is small
    hist = _series([i / 100 for i in range(101)], step=60)
    mv = steepest_move(hist, window_s=600)  # 10 minutes
    assert abs(mv["d_price"]) <= 0.12  # ~10 steps of 0.01


def test_steepest_move_too_short():
    assert steepest_move([{"t": 0, "p": 0.5}], window_s=3600) is None


def test_measure_shock_up_move_and_absorption():
    # 24h flat at 0.20, a fast jump to 0.85 over ~30 min, then 24h flat at 0.85.
    before = [0.20] * (24 * 60)
    jump = [0.20 + (0.85 - 0.20) * (i / 30) for i in range(1, 31)]
    after = [0.85] * (24 * 60)
    fine = _series(before + jump + after, step=60)
    mv = steepest_move(fine, window_s=6 * 3600)
    m = measure_shock(fine, mv, settle_tolerance=0.05, min_stable_seconds=1800)
    assert m["direction"] == "up"
    assert abs(m["p_before"] - 0.20) < 0.02
    assert abs(m["p_after"] - 0.85) < 0.02
    assert m["d_price"] > 0.6
    # Trigger lands on the actual jump (~the center), not 6h early.
    assert abs(m["trigger_ts"] - fine[len(before)]["t"]) <= 3600
    # Absorbed quickly after the move (well under an hour past move start).
    assert m["absorb_seconds"] is not None
    assert m["absorb_seconds"] <= 3600


def test_measure_shock_down_move():
    # ceasefire 'breaks': 0.95 -> 0.02 (collapse), stays low.
    fine = _series([0.95] * (12 * 60) + [0.02] * (12 * 60), step=60)
    mv = steepest_move(fine, window_s=6 * 3600)
    m = measure_shock(fine, mv, settle_tolerance=0.05, min_stable_seconds=1800)
    assert m["direction"] == "down"
    assert m["d_price"] < -0.8
    assert m["p_after"] < 0.1


def test_measure_shock_not_settled_when_volatile():
    # keeps swinging beyond tolerance after the move -> absorb_seconds is None
    fine = _series([0.2] * 50 + [0.8, 0.4, 0.9, 0.3, 0.85, 0.35] * 30, step=60)
    mv = steepest_move(fine, window_s=6 * 3600)
    m = measure_shock(fine, mv, settle_tolerance=0.05, min_stable_seconds=1800)
    assert m["absorb_seconds"] is None
