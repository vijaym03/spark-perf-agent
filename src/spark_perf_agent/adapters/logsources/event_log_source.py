from __future__ import annotations

import gzip
import io
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import zstandard

from spark_perf_agent.domain.models import (
    ExecutorInfo,
    Job,
    SparkApplication,
    Stage,
    TaskMetrics,
)


class EventLogSource:
    """Implements the LogSource port: reads a Spark event log into a SparkApplication.

    Accepts a single log file, or a rolling-log directory (eventlog_v2_*).
    Supports zstd (.zstd/.zst), gzip (.gz) and plain-text logs.
    """

    def load(self, location: str) -> SparkApplication:
        app = SparkApplication(app_id="unknown", name="unknown")
        builder = _ApplicationBuilder(app)
        for path in _event_files(Path(location)):
            for event in _read_events(path):
                builder.handle(event)
        return app


# ---------- reading: files -> events (no Spark knowledge here) ----------

def _rolling_index(path: Path) -> int:
    # events_3_local-123.zstd -> 3
    return int(path.name.split("_")[1])


def _event_files(path: Path) -> list[Path]:
    if path.is_file():
        return [path]
    if path.is_dir():
        files = [p for p in path.iterdir() if p.name.startswith("events_")]
        return sorted(files, key=_rolling_index)
    raise FileNotFoundError(f"No event log found at {path}")


def _read_lines(path: Path) -> Iterator[str]:
    if path.suffix in (".zstd", ".zst"):
        with path.open("rb") as raw:
            reader = zstandard.ZstdDecompressor().stream_reader(raw)
            yield from io.TextIOWrapper(reader, encoding="utf-8")
    elif path.suffix == ".gz":
        with gzip.open(path, "rt", encoding="utf-8") as f:
            yield from f
    else:
        with path.open("r", encoding="utf-8") as f:
            yield from f


def _read_events(path: Path) -> Iterator[dict[str, Any]]:
    for line in _read_lines(path):
        line = line.strip()
        if not line:
            continue
        try:
            yield json.loads(line)
        except json.JSONDecodeError:
            continue  # last line of an in-progress log can be cut off


# ---------- interpreting: events -> domain models ----------

class _ApplicationBuilder:
    def __init__(self, app: SparkApplication) -> None:
        self._app = app
        self._handlers = {
            "SparkListenerApplicationStart": self._on_app_start,
            "SparkListenerApplicationEnd": self._on_app_end,
            "SparkListenerEnvironmentUpdate": self._on_environment,
            "SparkListenerExecutorAdded": self._on_executor_added,
            "SparkListenerExecutorRemoved": self._on_executor_removed,
            "SparkListenerJobStart": self._on_job_start,
            "SparkListenerJobEnd": self._on_job_end,
            "SparkListenerStageSubmitted": self._on_stage_event,
            "SparkListenerStageCompleted": self._on_stage_event,
            "SparkListenerTaskEnd": self._on_task_end,
        }

    def handle(self, event: dict[str, Any]) -> None:
        handler = self._handlers.get(event.get("Event", ""))
        if handler is not None:
            handler(event)

    def _on_app_start(self, e: dict[str, Any]) -> None:
        self._app.app_id = e.get("App ID", "unknown")
        self._app.name = e.get("App Name", "unknown")
        self._app.start_ms = e.get("Timestamp")

    def _on_app_end(self, e: dict[str, Any]) -> None:
        self._app.end_ms = e.get("Timestamp")

    def _on_environment(self, e: dict[str, Any]) -> None:
        self._app.spark_conf = dict(e.get("Spark Properties", {}))

    def _on_executor_added(self, e: dict[str, Any]) -> None:
        executor_id = str(e["Executor ID"])
        info = e.get("Executor Info", {})
        self._app.executors[executor_id] = ExecutorInfo(
            executor_id=executor_id,
            cores=info.get("Total Cores", 0),
            added_ms=e.get("Timestamp"),
        )

    def _on_executor_removed(self, e: dict[str, Any]) -> None:
        executor = self._app.executors.get(str(e["Executor ID"]))
        if executor is not None:
            executor.removed_ms = e.get("Timestamp")

    def _on_job_start(self, e: dict[str, Any]) -> None:
        job_id = e["Job ID"]
        self._app.jobs[job_id] = Job(
            job_id=job_id,
            stage_ids=list(e.get("Stage IDs", [])),
            submitted_ms=e.get("Submission Time"),
        )

    def _on_job_end(self, e: dict[str, Any]) -> None:
        job = self._app.jobs.get(e["Job ID"])
        if job is not None:
            job.completed_ms = e.get("Completion Time")
            job.succeeded = e.get("Job Result", {}).get("Result") == "JobSucceeded"

    def _on_stage_event(self, e: dict[str, Any]) -> None:
        info = e["Stage Info"]
        stage = self._get_or_create_stage(info["Stage ID"], info)
        stage.attempt_id = info.get("Stage Attempt ID", stage.attempt_id)
        stage.name = info.get("Stage Name", stage.name)
        stage.num_tasks = info.get("Number of Tasks", stage.num_tasks)
        if info.get("Submission Time") is not None:
            stage.submitted_ms = info["Submission Time"]
        if info.get("Completion Time") is not None:
            stage.completed_ms = info["Completion Time"]

    def _on_task_end(self, e: dict[str, Any]) -> None:
        stage = self._get_or_create_stage(e["Stage ID"], None)
        task_info = e.get("Task Info", {})
        metrics = e.get("Task Metrics") or {}  # missing for some failed tasks
        shuffle_read = metrics.get("Shuffle Read Metrics", {})
        reason = e.get("Task End Reason", {}).get("Reason", "Success")

        stage.tasks.append(
            TaskMetrics(
                task_id=task_info.get("Task ID", -1),
                stage_id=stage.stage_id,
                executor_id=str(task_info.get("Executor ID", "")),
                duration_ms=task_info.get("Finish Time", 0) - task_info.get("Launch Time", 0),
                gc_time_ms=metrics.get("JVM GC Time", 0),
                input_bytes=metrics.get("Input Metrics", {}).get("Bytes Read", 0),
                shuffle_read_bytes=shuffle_read.get("Remote Bytes Read", 0)
                + shuffle_read.get("Local Bytes Read", 0),
                shuffle_write_bytes=metrics.get("Shuffle Write Metrics", {}).get(
                    "Shuffle Bytes Written", 0
                ),
                memory_spilled_bytes=metrics.get("Memory Bytes Spilled", 0),
                disk_spilled_bytes=metrics.get("Disk Bytes Spilled", 0),
                failed=bool(task_info.get("Failed", False)) or reason != "Success",
            )
        )

    def _get_or_create_stage(self, stage_id: int, info: dict[str, Any] | None) -> Stage:
        stage = self._app.stages.get(stage_id)
        if stage is None:
            stage = Stage(
                stage_id=stage_id,
                attempt_id=(info or {}).get("Stage Attempt ID", 0),
                name=(info or {}).get("Stage Name", ""),
                num_tasks=(info or {}).get("Number of Tasks", 0),
            )
            self._app.stages[stage_id] = stage
        return stage