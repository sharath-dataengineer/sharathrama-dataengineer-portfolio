"""
Pipeline failure risk predictor.

Scores each completed stage on the 8 features documented in README §3,
computed against a per-pipeline EMA baseline. Risk ≥ 0.70 (P2) triggers the
LLM advisory path.

Primary scorer is a LightGBM binary classifier; when the model file is absent
or prediction fails, it falls back to the weighted rule-based scorer in README
§4 — so the system degrades toward alerting rather than silence.

The feature extraction, tier assignment, rule-based scoring, and EMA update are
pure functions (no Spark, no LightGBM) so they are unit-testable directly.
Anonymized reference implementation.
"""

import json

from metrics import StageMetrics

# 8 features — see README §3
FEATURE_COLS = [
    "duration_ratio",
    "shuffle_ratio",
    "spill_bytes",
    "executor_losses",
    "gc_ratio",
    "progress_ratio",
    "remaining_stages",
    "early_stage",
]

# Baseline-tracked raw metrics (EMA), used to normalize ratio features
BASELINE_COLS = ["duration_ms", "shuffle_bytes"]

# Policy tiers — drive notification routing and LLM advisory invocation
RISK_TIERS = [
    ("P1", 0.85),   # immediate page + LLM advisory
    ("P2", 0.70),   # alert + LLM advisory
    ("P3", 0.50),   # alert only, no LLM call
]

GB = 1024 ** 3


def extract_features(stage: StageMetrics, baseline: dict) -> dict:
    """
    Compute the 8 risk features. Ratio features fall back to 1.0 (== baseline)
    when no baseline exists yet, so a cold-start pipeline never looks anomalous.
    """
    base_duration = baseline.get("duration_ms") or stage.duration_ms or 1
    base_shuffle = baseline.get("shuffle_bytes") or stage.shuffle_bytes or 1

    progress_ratio = stage.stage_id / max(stage.total_stages, 1)

    return {
        "duration_ratio":   stage.duration_ms / max(base_duration, 1),
        "shuffle_ratio":    stage.shuffle_bytes / max(base_shuffle, 1),
        "spill_bytes":      float(stage.spill_bytes),
        "executor_losses":  float(stage.executor_losses),
        "gc_ratio":         stage.jvm_gc_time_ms / max(stage.executor_run_time_ms, 1),
        "progress_ratio":   progress_ratio,
        "remaining_stages": float(max(stage.total_stages - stage.stage_id, 0)),
        "early_stage":      1.0 if progress_ratio < 0.2 else 0.0,
    }


def assign_tier(score: float) -> str:
    for label, threshold in RISK_TIERS:
        if score >= threshold:
            return label
    return "OK"


def rule_based_score(features: dict) -> float:
    """
    Weighted fallback scorer (README §4). Intentionally conservative —
    can reach 1.0 — so it fails toward alerting rather than missing a failure.
    """
    score = 0.0
    if features["duration_ratio"] > 3:
        score += 0.30
    if features["spill_bytes"] > 10 * GB:
        score += 0.30
    if features["executor_losses"] > 3:
        score += 0.30
    if features["shuffle_ratio"] > 3:
        score += 0.20
    if features["gc_ratio"] > 0.5:
        score += 0.20
    # Early degradation carries higher forward risk
    if features["early_stage"] == 1.0 and score > 0.3:
        score += 0.10
    return min(score, 1.0)


def update_ema(baseline: dict, stage: StageMetrics, alpha: float = 0.1) -> dict:
    """EMA update of the baseline-tracked raw metrics. Returns updated baseline."""
    raw = {"duration_ms": stage.duration_ms, "shuffle_bytes": stage.shuffle_bytes}
    updated = dict(baseline)
    for col in BASELINE_COLS:
        prev = baseline.get(col, raw[col])
        updated[col] = alpha * raw[col] + (1 - alpha) * prev
    return updated


class RiskPredictor:
    """Wraps the pure functions with a LightGBM model and a JSON baseline store."""

    def __init__(self, model_path: str | None, baseline_path: str):
        self.model = self._load_model(model_path)
        with open(baseline_path) as f:
            # { pipeline_name: { "duration_ms": ema, "shuffle_bytes": ema } }
            self.baselines: dict = json.load(f)

    @staticmethod
    def _load_model(model_path: str | None):
        if not model_path:
            return None
        try:
            import lightgbm as lgb
            return lgb.Booster(model_file=model_path)
        except Exception:
            return None  # fall back to rule-based scorer

    def score(self, stage: StageMetrics) -> dict:
        baseline = self.baselines.get(stage.pipeline_name, {})
        features = extract_features(stage, baseline)

        if self.model is not None:
            try:
                import numpy as np
                vec = np.array([features[c] for c in FEATURE_COLS],
                               dtype=np.float32).reshape(1, -1)
                risk = float(self.model.predict(vec)[0])
            except Exception:
                risk = rule_based_score(features)
        else:
            risk = rule_based_score(features)

        return {
            "pipeline":   stage.pipeline_name,
            "stage_id":   stage.stage_id,
            "risk_score": round(risk, 4),
            "tier":       assign_tier(risk),
            "features":   features,
        }

    def update_baseline(self, stage: StageMetrics, alpha: float = 0.1) -> None:
        current = self.baselines.get(stage.pipeline_name, {})
        self.baselines[stage.pipeline_name] = update_ema(current, stage, alpha)
