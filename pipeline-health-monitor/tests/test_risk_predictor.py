"""
Unit tests for the pure risk-scoring logic.

No Spark, no LightGBM, no Bedrock required — these exercise feature extraction,
tier thresholds, the rule-based fallback scorer, and the EMA baseline update.
"""

from datetime import datetime

import pytest

from metrics import StageMetrics
from risk_predictor import (
    assign_tier,
    extract_features,
    rule_based_score,
    update_ema,
    GB,
)


def make_stage(**overrides) -> StageMetrics:
    base = dict(
        pipeline_name="fact_conversion",
        stage_id=2,
        total_stages=25,
        start_time=datetime(2024, 1, 1, 0, 0, 0),
        duration_ms=60_000,
        shuffle_read_bytes=1 * GB,
        shuffle_write_bytes=1 * GB,
        spill_bytes=0,
        jvm_gc_time_ms=1_000,
        executor_run_time_ms=100_000,
        executor_losses=0,
        num_tasks=200,
        failed_tasks=0,
    )
    base.update(overrides)
    return StageMetrics(**base)


# ── extract_features ─────────────────────────────────────────────────────────

def test_cold_start_ratios_default_to_one():
    """With no baseline, ratio features must be 1.0 — never look anomalous."""
    stage = make_stage()
    f = extract_features(stage, baseline={})
    assert f["duration_ratio"] == pytest.approx(1.0)
    assert f["shuffle_ratio"] == pytest.approx(1.0)


def test_duration_ratio_against_baseline():
    stage = make_stage(duration_ms=180_000)        # 3x the baseline
    f = extract_features(stage, baseline={"duration_ms": 60_000})
    assert f["duration_ratio"] == pytest.approx(3.0)


def test_early_stage_flag_and_progress():
    early = extract_features(make_stage(stage_id=2, total_stages=25), {})
    late = extract_features(make_stage(stage_id=20, total_stages=25), {})
    assert early["early_stage"] == 1.0          # 2/25 = 0.08 < 0.2
    assert late["early_stage"] == 0.0
    assert late["remaining_stages"] == 5.0


def test_gc_ratio():
    stage = make_stage(jvm_gc_time_ms=60_000, executor_run_time_ms=100_000)
    f = extract_features(stage, {})
    assert f["gc_ratio"] == pytest.approx(0.6)


# ── assign_tier ──────────────────────────────────────────────────────────────

@pytest.mark.parametrize("score,tier", [
    (0.95, "P1"),
    (0.85, "P1"),
    (0.70, "P2"),
    (0.50, "P3"),
    (0.49, "OK"),
    (0.0, "OK"),
])
def test_tier_thresholds(score, tier):
    assert assign_tier(score) == tier


# ── rule_based_score ─────────────────────────────────────────────────────────

def test_healthy_stage_scores_zero():
    f = extract_features(make_stage(), baseline={"duration_ms": 60_000,
                                                 "shuffle_bytes": 2 * GB})
    assert rule_based_score(f) == 0.0


def test_slow_spilling_early_stage_escalates():
    """>3x duration (+0.30) + 12GB spill (+0.30) + early-stage multiplier (+0.10)."""
    stage = make_stage(duration_ms=200_000, spill_bytes=12 * GB,   # ratio 3.33 > 3
                       stage_id=1, total_stages=25)
    f = extract_features(stage, baseline={"duration_ms": 60_000})
    assert rule_based_score(f) == pytest.approx(0.70)


def test_duration_ratio_threshold_is_strict():
    """A ratio of exactly 3.0 does NOT trip the >3 rule — boundary check."""
    stage = make_stage(duration_ms=180_000)                        # ratio == 3.0
    f = extract_features(stage, baseline={"duration_ms": 60_000})
    assert rule_based_score(f) == 0.0


def test_score_is_clamped_to_one():
    stage = make_stage(duration_ms=300_000, spill_bytes=20 * GB,
                       executor_losses=5, shuffle_read_bytes=10 * GB,
                       shuffle_write_bytes=10 * GB, jvm_gc_time_ms=80_000,
                       executor_run_time_ms=100_000, stage_id=1, total_stages=25)
    f = extract_features(stage, baseline={"duration_ms": 60_000, "shuffle_bytes": 1 * GB})
    assert rule_based_score(f) == 1.0


# ── update_ema ───────────────────────────────────────────────────────────────

def test_ema_moves_toward_new_value():
    stage = make_stage(duration_ms=120_000)
    updated = update_ema({"duration_ms": 60_000}, stage, alpha=0.1)
    # 0.1*120k + 0.9*60k = 66k
    assert updated["duration_ms"] == pytest.approx(66_000)


def test_ema_seeds_from_first_observation():
    stage = make_stage(duration_ms=90_000, shuffle_read_bytes=GB, shuffle_write_bytes=GB)
    updated = update_ema({}, stage, alpha=0.1)
    # No prior baseline → prev == current → value unchanged
    assert updated["duration_ms"] == pytest.approx(90_000)
    assert updated["shuffle_bytes"] == pytest.approx(2 * GB)
