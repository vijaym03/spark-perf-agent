from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class TaskMetrics:
    task_id: int
    stage_id: int
    executor_id: str
    duration_ms: int
    gc_time_ms: int = 0
    input_bytes: int = 0
    shuffle_read_bytes: int = 0
    shuffle_write_bytes: int = 0
    memory_spilled_bytes: int = 0
    disk_spilled_bytes: int = 0
    failed: bool = False


@dataclass
class Stage:
    stage_id: int
    attempt_id: int
    name: str
    num_tasks: int
    tasks: list[TaskMetrics] = field(default_factory=list)
    submitted_ms: int | None = None
    completed_ms: int | None = None

    @property
    def duration_ms(self) -> int | None:
        if self.submitted_ms is None or self.completed_ms is None:
            return None
        return self.completed_ms - self.submitted_ms


@dataclass
class Job:
    job_id: int
    stage_ids: list[int]
    submitted_ms: int | None = None
    completed_ms: int | None = None
    succeeded: bool = True


@dataclass
class ExecutorInfo:
    executor_id: str
    cores: int
    added_ms: int | None = None
    removed_ms: int | None = None


@dataclass
class SparkApplication:
    app_id: str
    name: str
    spark_conf: dict[str, str] = field(default_factory=dict)
    jobs: dict[int, Job] = field(default_factory=dict)
    stages: dict[int, Stage] = field(default_factory=dict)
    executors: dict[str, ExecutorInfo] = field(default_factory=dict)
    start_ms: int | None = None
    end_ms: int | None = None