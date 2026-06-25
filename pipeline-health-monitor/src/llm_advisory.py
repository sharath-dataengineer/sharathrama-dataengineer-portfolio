"""
LLM-powered root cause advisory via Amazon Bedrock (Claude).

Called for P1/P2 risk alerts. Returns a structured advisory — root cause,
likely symptoms, and recommended actions — so the on-call engineer opens
the Slack alert with a diagnosis, not a log dump.

Anonymized reference implementation.
"""

import json
import boto3

from metrics import StageMetrics

BEDROCK_MODEL = "anthropic.claude-3-sonnet-20240229-v1:0"
MAX_TOKENS = 600

PROMPT_TEMPLATE = """\
You are a Spark pipeline reliability engineer reviewing a live production alert.
A stage has been scored high-risk by the LightGBM predictor. Diagnose the likely root cause.

Pipeline: {pipeline_name}
Stage ID: {stage_id}
Risk score: {risk_score} — tier: {tier}

Stage metrics vs. baseline:
  Duration:            {duration_ms:>10,} ms   (baseline: {baseline_duration_ms:>10,} ms, ratio: {duration_ratio:.2f}x)
  Shuffle read:        {shuffle_read_gb:>8.2f} GB
  Shuffle write:       {shuffle_write_gb:>8.2f} GB
  Spill:               {spill_gb:>8.2f} GB
  Failed tasks:        {failed_tasks} / {num_tasks}
  Peak executor mem:   {peak_mem_gb:>8.2f} GB

Return ONLY a JSON object — no prose outside the JSON:
{{
  "root_cause": "<one sentence identifying the most likely cause>",
  "likely_symptoms": ["<symptom>", "<symptom>"],
  "recommended_actions": ["<action>", "<action>"],
  "urgency": "immediate | monitor | defer"
}}
"""


def get_advisory(
    stage: StageMetrics,
    risk_result: dict,
    baseline: dict,
) -> dict:
    """
    Invoke Claude via Bedrock and return a structured advisory dict.
    Falls back to a minimal dict on any API or parse error — never raises.
    """
    baseline_duration = baseline.get("duration_ms", stage.duration_ms or 1)
    duration_ratio = (stage.duration_ms or 0) / max(baseline_duration, 1)

    prompt = PROMPT_TEMPLATE.format(
        pipeline_name=stage.pipeline_name,
        stage_id=stage.stage_id,
        risk_score=risk_result["risk_score"],
        tier=risk_result["tier"],
        duration_ms=stage.duration_ms or 0,
        baseline_duration_ms=int(baseline_duration),
        duration_ratio=duration_ratio,
        shuffle_read_gb=(stage.shuffle_read_bytes or 0) / 1e9,
        shuffle_write_gb=(stage.shuffle_write_bytes or 0) / 1e9,
        spill_gb=(stage.spill_bytes or 0) / 1e9,
        failed_tasks=stage.failed_tasks,
        num_tasks=stage.num_tasks,
        peak_mem_gb=(stage.peak_executor_memory or 0) / 1e9,
    )

    try:
        client = boto3.client("bedrock-runtime", region_name="us-east-1")
        response = client.invoke_model(
            modelId=BEDROCK_MODEL,
            body=json.dumps({
                "anthropic_version": "bedrock-2023-05-31",
                "max_tokens": MAX_TOKENS,
                "messages": [{"role": "user", "content": prompt}],
            }),
        )
        text = json.loads(response["body"].read())["content"][0]["text"]
        return json.loads(text)

    except json.JSONDecodeError as e:
        return {"root_cause": f"LLM response parse error: {e}", "urgency": "monitor"}
    except Exception as e:
        return {"root_cause": f"Advisory unavailable: {e}", "urgency": "monitor"}
