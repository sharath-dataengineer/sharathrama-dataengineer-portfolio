"""
Custom SparkListener: captures per-stage metrics for risk prediction.

On each stage completion it reads TaskMetrics and pushes a StageMetrics record
to a queue consumed by the feature extractor and risk predictor.

Deployment note: in production the listener is a JVM (Scala) class wired via
`spark.extraListeners`, which is the robust path at fleet scale — py4j callback
listeners can drop events under heavy load. This Python file is a faithful
reference of the same logic, attached via `addSparkListener` (see
`register_listener`) for local/PySpark use.

The 8 features derived downstream (README §3) are computed in risk_predictor
from the raw counters captured here.

Anonymized reference implementation.
"""

import queue
import threading
from datetime import datetime

from pyspark import SparkContext
from pyspark.java_gateway import ensure_callback_server_started

from metrics import StageMetrics


class PipelineHealthListener:
    """
    Implements SparkListenerInterface via py4j callback.
    One listener instance per pipeline job; registered at job start.
    """

    def __init__(self, pipeline_name: str, event_queue: queue.Queue):
        self.pipeline_name = pipeline_name
        self.event_queue = event_queue
        self._stages: dict[int, StageMetrics] = {}
        self._total_stages = 0
        self._executor_losses = 0   # accumulated across the job
        self._lock = threading.Lock()

    def onJobStart(self, job_start) -> None:
        # Total stage count gives downstream the progress_ratio / remaining_stages features
        with self._lock:
            self._total_stages = len(job_start.stageInfos())

    def onExecutorRemoved(self, executor_removed) -> None:
        # Don't alert per-removal — Spark reschedules. Accumulate as a risk feature.
        with self._lock:
            self._executor_losses += 1

    def onStageSubmitted(self, stage_submitted) -> None:
        info = stage_submitted.stageInfo()
        with self._lock:
            self._stages[info.stageId()] = StageMetrics(
                pipeline_name=self.pipeline_name,
                stage_id=info.stageId(),
                total_stages=self._total_stages,
                start_time=datetime.utcnow(),
                num_tasks=info.numTasks(),
            )

    def onStageCompleted(self, stage_completed) -> None:
        info = stage_completed.stageInfo()
        sid = info.stageId()
        tm = info.taskMetrics()

        with self._lock:
            stage = self._stages.get(sid)
            if stage is None:
                return

            stage.end_time = datetime.utcnow()
            stage.duration_ms = int(
                (stage.end_time - stage.start_time).total_seconds() * 1000
            )
            stage.status = "FAILED" if info.failureReason().isDefined() else "SUCCEEDED"
            stage.input_bytes          = tm.inputMetrics().bytesRead()
            stage.output_bytes         = tm.outputMetrics().bytesWritten()
            stage.shuffle_read_bytes   = tm.shuffleReadMetrics().totalBytesRead()
            stage.shuffle_write_bytes  = tm.shuffleWriteMetrics().bytesWritten()
            stage.spill_bytes          = tm.memoryBytesSpilled() + tm.diskBytesSpilled()
            stage.jvm_gc_time_ms       = tm.jvmGCTime()
            stage.executor_run_time_ms = tm.executorRunTime()
            stage.peak_executor_memory = tm.peakExecutionMemory()
            stage.failed_tasks         = info.numFailedTasks()
            stage.executor_losses      = self._executor_losses

            self.event_queue.put(stage)

    def onJobEnd(self, job_end) -> None:
        pass

    class Java:
        implements = ["org.apache.spark.scheduler.SparkListenerInterface"]


def register_listener(sc: SparkContext, pipeline_name: str) -> queue.Queue:
    """Attach listener to SparkContext. Returns queue of completed StageMetrics."""
    ensure_callback_server_started(sc._gateway)
    event_queue: queue.Queue = queue.Queue()
    listener = PipelineHealthListener(pipeline_name, event_queue)
    sc._jsc.sc().addSparkListener(listener)
    return event_queue
