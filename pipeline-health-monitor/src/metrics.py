"""
StageMetrics — the per-stage record captured by the SparkListener and scored
by the risk predictor.

Kept in its own module (no pyspark / lightgbm imports) so the pure scoring
logic and its unit tests can import it without a Spark or ML runtime.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Optional


@dataclass
class StageMetrics:
    pipeline_name: str
    stage_id: int
    total_stages: int
    start_time: datetime
    end_time: Optional[datetime] = None
    duration_ms: int = 0
    # Byte counters
    input_bytes: int = 0
    output_bytes: int = 0
    shuffle_read_bytes: int = 0
    shuffle_write_bytes: int = 0
    spill_bytes: int = 0               # memory + disk spill
    # JVM / executor signals
    jvm_gc_time_ms: int = 0
    executor_run_time_ms: int = 0
    executor_losses: int = 0           # accumulated for the job, not per-stage
    peak_executor_memory: int = 0
    # Task signals
    num_tasks: int = 0
    failed_tasks: int = 0
    status: str = "RUNNING"            # RUNNING | SUCCEEDED | FAILED

    @property
    def shuffle_bytes(self) -> int:
        return self.shuffle_read_bytes + self.shuffle_write_bytes
