# Pipeline Health Monitor — Proactive Failure Prevention for Spark on EMR

> Anonymized. All system, package, and infrastructure names are illustrative placeholders. Figures are representative.

## TL;DR

70+ Spark-on-EMR pipelines running a daily mart build. A single slow or failed pipeline blocks the downstream reporting layer and pages on-call after the fact — too late to prevent downstream impact. This system moves the intervention window **from after-failure to during-execution** by predicting failure risk at stage-completion time and delivering an AI-assisted diagnosis before the job finishes.

**Cost to operate: ~$30–40/month** (Lambda + DynamoDB + LLM inference via AWS Bedrock).

---

## 1. The Problem

The ERC data foundation is a sequenced pipeline build: dimensions first, then facts, then reporting. If a fact pipeline's stage 3 of 25 silently degrades — shuffle 4x normal, disk spill starting — the job will likely fail at stage 18. By then, the downstream reporting layer has missed its SLA window, dashboards are stale, and on-call is paged reactively to an already-failed job.

The reactive posture had three failure modes:

| Failure mode | Impact |
|---|---|
| Long-running stage with no signal | Job runs for 3+ hours, fails, on-call paged after midnight |
| Gradual resource degradation | No single threshold breached until OOM; hard to diagnose from logs alone |
| Cascading dependency failure | One fact failure holds up three reporting pipelines |

What was needed: **risk prediction at stage-completion time**, with enough context to either self-heal (tune the next run) or alert on-call early enough to intervene.

---

## 2. Architecture

```mermaid
flowchart TB
    subgraph spark["Spark on EMR Serverless"]
        SL[SparkListener\nplugged in via spark.extraListeners]
    end

    subgraph lambda["AWS Lambda"]
        RL[Receiver Lambda\nAI Path + Fast Path]
        LP[Log Parser Lambda\nCloudWatch error extraction]
    end

    subgraph store["State — DynamoDB"]
        BT[(step_baselines\npipeline × step_id)]
        PT[(pending_metrics\nper job run, TTL 24h)]
        PR[(pipeline_registry\nowner, on-call, runbook)]
    end

    subgraph intelligence["Intelligence"]
        FE[Feature Extractor\n8 features vs baseline]
        RP[Risk Predictor\nLightGBM + rule fallback]
        PE[Policy Engine\nP1 / P2 / P3 + rate limit]
        LA[LLM Advisor\nClaude via Bedrock]
    end

    subgraph notify["Notification"]
        SL2[Slack]
        PD[PagerDuty]
    end

    SL -->|STAGE_COMPLETED\nJOB_FAILED\nJOB_COMPLETED| RL
    RL --> FE --> RP --> PE
    PE -->|P1 or P2| LA
    PE -->|should_alert| SL2
    PE -->|P1 should_page| PD
    RL --> BT
    RL --> PT
    PR --> RL
    LP -.->|error detail on failure| RL
```

### The SparkListener

A custom `SparkListener` attached to every Spark job via `spark.extraListeners` configuration — no code changes required in the pipeline engine. On each stage completion it collects from `TaskMetrics`:

- Stage duration, shuffle read/write bytes, disk spill bytes
- Executor run time, JVM GC time
- Records read/written, task count
- Accumulated executor losses (tracked across the job, not per-stage)

Executor removals are **not individually alerted** — Spark reschedules tasks to remaining executors and jobs often survive. Instead, the loss count is accumulated and forwarded with the next stage-completion event as a risk feature.

### Two-Path Design

| Path | Triggers on | Latency | What it does |
|---|---|---|---|
| **Fast Path** | `JOB_FAILED`, `STAGE_FAILED` | < 1 second | Immediate Slack + PagerDuty; no ML involved |
| **AI Path** | `STAGE_COMPLETED` | 2–3 seconds | Feature extraction → risk scoring → optional LLM advisory → conditional alert |
| **Baseline Path** | `JOB_COMPLETED` | async | Promote pending stage metrics to baselines (success only) |

The fast path exists because reactive alerting is still necessary — it's the safety net. The AI path is the proactive layer that fires while the job is still running.

---

## 3. Feature Engineering

8 features computed per stage against a per-pipeline-per-step baseline stored in DynamoDB:

| Feature | Computation | What it captures |
|---|---|---|
| `duration_ratio` | current duration / baseline avg duration | Stage running slower than normal |
| `shuffle_ratio` | current shuffle bytes / baseline avg shuffle | Data volume spike or skew |
| `spill_bytes` | raw disk spill bytes | Memory pressure — leading indicator of OOM |
| `executor_losses` | accumulated losses for this job run | Cluster instability, spot reclamation |
| `gc_ratio` | GC time / executor run time | JVM heap pressure — precedes OOM and straggler tasks |
| `progress_ratio` | step_id / total_stages | How far into the job (context for risk magnitude) |
| `remaining_stages` | total_stages − step_id | How much work is still at risk if the job fails |
| `early_stage` | 1 if progress_ratio < 0.2 | Early degradation signal carries higher forward risk |

The first four are the strongest failure predictors. `early_stage` is a multiplier: a `duration_ratio` of 3x at stage 2 is more alarming than the same ratio at stage 22.

---

## 4. Risk Predictor

A LightGBM binary classifier (primary) trained on historical `[feature_vector, did_job_fail]` records. Falls back to a weighted rule-based scorer when the model file is absent or prediction fails.

**Rule-based fallback scoring (representative thresholds):**

| Condition | Score added |
|---|---|
| `duration_ratio` > 3× | +0.30 |
| `spill_bytes` > 10 GB | +0.30 |
| `executor_losses` > 3 | +0.30 |
| `shuffle_ratio` > 3× | +0.20 |
| `gc_ratio` > 50% | +0.20 |
| Early stage + score > 0.3 | +0.10 |

The fallback is intentionally conservative (can reach 1.0) so it fails toward alerting rather than missing a real failure.

---

## 5. Baseline Management — The Pending/Committed Pattern

The hardest problem in anomaly detection on time-series metrics is **baseline pollution**: if a degraded run updates the baseline, future degraded runs look normal. The system uses a two-table pattern to prevent this:

```mermaid
sequenceDiagram
    participant SP as Spark Job
    participant RL as Receiver Lambda
    participant PT as pending_metrics
    participant BT as step_baselines

    SP->>RL: STAGE_COMPLETED (step 3, metrics)
    RL->>PT: store_pending(job_run_id, step_3, metrics, z_score)
    SP->>RL: STAGE_COMPLETED (step 4, metrics)
    RL->>PT: store_pending(job_run_id, step_4, metrics, z_score)
    SP->>RL: JOB_COMPLETED (SUCCESS)
    RL->>PT: read all pending for job_run_id
    RL->>BT: update_baselines (EMA, z-score gated)
    RL->>PT: delete pending records

    Note over PT: If JOB_FAILED instead:
    SP->>RL: JOB_FAILED
    RL->>PT: discard_pending (no baseline update)
```

**Key properties:**
- Stage metrics are only promoted to the baseline table after **successful job completion**. A failed job's metrics are discarded — they represent an aberrant run, not a new normal.
- Baseline updates use **Exponential Moving Average** (α = 0.1), so the baseline tracks gradual data volume growth without oscillating on day-to-day variance.
- An **adaptive α based on z-score** prevents outlier runs from polluting baselines even when the job succeeds:

| z-score | Interpretation | α applied |
|---|---|---|
| ≤ 2 | Normal run | 0.10 (full update) |
| 2–3 | Unusual but successful | 0.02 (minimal update) |
| > 3 | Anomalous — skip | 0.00 (no update) |
| sample_count < 5 | Cold start / learning | 0.20 (learn fast) |

Pending records carry a 24-hour TTL so orphaned records (Lambda crash, network failure) self-clean from DynamoDB.

---

## 6. Policy Engine

Converts a risk score (0–1) into an action:

| Priority | Risk threshold | Action | LLM advisory |
|---|---|---|---|
| **P1 — Critical** | > 70% | Slack alert + PagerDuty page | Yes |
| **P2 — Warning** | > 50% | Slack alert | Yes |
| **P3 — Info** | > 30% | Log only | No |
| Normal | ≤ 30% | No action | No |

Rate limiting (5-minute cooldown per pipeline) prevents alert spam on long-running degraded stages. A degraded 2-hour job should produce one alert, not 40.

---

## 7. LLM Advisory (Claude via AWS Bedrock)

For P1 and P2 alerts, the system invokes Claude via Bedrock with a structured prompt containing the pipeline name, stage number, risk score, and the key metric ratios (duration, shuffle, spill, GC, executor losses). The model is asked for:

1. **Most likely root cause** (1–2 sentences)
2. **Immediate actions** (2–3 bullet points)
3. **Spark config suggestions** (if applicable)

The advisory is appended as a separate attachment in the Slack alert with `MAX_TOKENS = 500` — specific and actionable, not an essay.

**A rule-based fallback** generates canned recommendations when Bedrock is unavailable (network error, throttle) so the alert is never empty. The fallback maps feature thresholds to known remediation patterns (e.g., `spill_bytes > 1 GB → "increase spark.executor.memory or reduce partition size"`).

This design keeps the LLM in an **advisory role** — it enriches the alert, it does not make the alerting decision. The policy engine decides; the LLM explains.

---

## 8. Pipeline Registry

Each pipeline has a DynamoDB record with:
- `owner_email`, `owner_slack_id` — who owns this pipeline
- `pagerduty_service_id` — which PD service to page
- `runbook_url` — linked directly in the Slack alert
- `slack_channel` — override the default alert channel

A default record exists for unregistered pipelines so new pipelines are covered immediately at deploy time, before a team has explicitly registered them.

---

## 9. Infrastructure & Cost

| Component | AWS service | Purpose |
|---|---|---|
| SparkListener JAR | S3 | Attached to every Spark job at submit time |
| Receiver Lambda | Lambda Function URL | Main event handler (AI + fast path) |
| Log Parser Lambda | CloudWatch subscription | Extract structured error details from EMR logs |
| Baselines table | DynamoDB | Per-pipeline × per-step EMA baselines |
| Pending table | DynamoDB + TTL | Stage metrics pending job outcome |
| Registry table | DynamoDB | Pipeline ownership + routing metadata |

Monthly cost at ~70 pipelines running daily (~2,000 Lambda invocations/day):

| Component | Est. monthly |
|---|---|
| Lambda (both functions) | ~$7 |
| DynamoDB (reads + writes + storage) | ~$5 |
| Bedrock (Claude, P1/P2 only, ~5% of stages) | ~$15–25 |
| **Total** | **~$30–40** |

---

## 10. Companion: LLM-Augmented Data Quality Observability

> A separate system built alongside the pipeline health monitor, addressing a different failure mode: data that lands successfully but is statistically wrong.

The pipeline health monitor catches execution failures — jobs that slow down, spill, or crash. But the class of failure it cannot catch is a pipeline that completes cleanly and writes bad data: a source feed that doubled in volume due to a restatement, a column that shifted its distribution, a partition that arrived half-populated.

This companion system addressed that gap with two capabilities:

### Auto-Calibrated Statistical Thresholds

Manual DQ threshold maintenance does not scale. If a fact table normally receives 5M rows/day, hard-coding `> 4M rows` as the volume floor breaks every time the business grows or seasonality shifts. The system reads **historical partition distributions** (row counts, null rates, value distributions per key column) from the last 30 days and derives thresholds automatically:

- Volume bounds: `mean ± 2σ` from recent partitions, recomputed weekly
- Null rate bounds: per-column, per-table, drift-aware
- Distribution shift: KL-divergence on key categorical columns (product, region, channel)

Thresholds update without human intervention. A business growing 20% quarter-over-quarter does not trigger false positive alerts.

### LLM-Generated Anomaly Explanations

When a threshold breach fires, the on-call alert includes the raw signal (partition date, column, observed vs. expected value) but not the cause. The system passes the anomaly context to Claude via AWS Bedrock with a structured prompt:

- Which partition breached, which metric, observed vs. expected
- Recent upstream partition volumes for the source tables feeding this table
- Schema change history for the last 7 days
- Recent deploy log summary

The response is a **plain-language hypothesis** ("volume drop in `fact_pipeline_activity` for 2024-03-15 is consistent with the `staging.contact_standardized` source arriving 40% under-volume for the same date — check upstream ingestion for that partition") surfaced directly in the Slack alert thread.

This is not decision-making — the engineer still triages and acts. But it compresses the first 20 minutes of diagnosis into 30 seconds.

### Outcome

- **60% reduction in DQ triage time** — engineers spend less time assembling context, more time fixing.
- **50% reduction in data incidents** reaching downstream consumers — auto-calibrated thresholds catch distribution shifts that static bounds miss.
- **30% → 90%+ pipeline test coverage** — the same statistical profiling infrastructure was used to generate DQ test scaffolding for pipelines that had none.

---

## 11. What I Would Build Next

- **Feedback loop for the model**: Capture whether an alerted pipeline actually failed downstream. Feed labeled examples back into LightGBM training rather than relying on the initial training set.
- **Anomaly-aware retrigger**: When P1 fires mid-job, automatically queue a same-day re-run with a higher executor memory profile — self-healing rather than just alerting.
- **Baseline drift detection**: Alert when the baseline itself is trending (e.g., average shuffle bytes growing 10% week-over-week) — that's a signal that input data volumes or upstream queries have changed structurally.
- **Cross-pipeline correlation**: The risk model treats each pipeline independently. A high `spill_bytes` on `dim_advisor` at the same time as high `shuffle_ratio` on `fact_recommendation_event` is a correlated signal (shared source, shared hot key). A cross-pipeline view would surface cluster-level issues faster.
- **Move to Iceberg targets**: Current targets are partitioned Parquet with `rundatetime=` dynamic overwrite. Iceberg MERGE INTO would eliminate the pending/committed table pattern — ACID semantics handle the "don't update baseline from failed run" problem natively.

---

## 12. Reference Implementation

Anonymized source files for the three core components:

| File | What it implements |
|------|-------------------|
| [`src/spark_listener.py`](./src/spark_listener.py) | Custom SparkListener — captures 8 stage metrics per completed stage via py4j callback, pushes to consumer queue |
| [`src/risk_predictor.py`](./src/risk_predictor.py) | LightGBM risk scorer — normalizes features against EMA baseline, returns risk score + policy tier (P1/P2/P3/OK), updates baseline on success |
| [`src/llm_advisory.py`](./src/llm_advisory.py) | Bedrock/Claude advisory — builds structured prompt from stage metrics vs. baseline, returns root cause + recommended actions as JSON |

---

## 13. Related

- [Enterprise data foundation](../enterprise-data-foundation/) — the mart this system monitors; the DQ gates downstream are what a late or failed pipeline ultimately threatens
- [Enterprise data foundation — operational runbook](../enterprise-data-foundation/docs/operational-runbook.md) — the runbook URLs surfaced in P1/P2 alerts
- [Spark performance playbook](../spark-performance-playbook/) — the Spark tuning knowledge that informs the LLM advisory config suggestions
- [Autonomous data platform](../autonomous-data-platform/) — the portfolio repo that extends this pattern to a full autonomous platform
