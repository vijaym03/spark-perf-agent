from __future__ import annotations

import math
from dataclasses import dataclass
from statistics import median

from spark_perf_agent.domain.findings import (
    Evidence,
    Finding,
    Recommendation,
    Severity,
)
from spark_perf_agent.domain.models import SparkApplication, Stage

MB = 1024 * 1024
GB = 1024 * MB


@dataclass(frozen=True)
class SpillConfig:
    min_disk_spill_bytes: int = 100 * MB       # ignore smaller spills
    critical_disk_spill_bytes: int = 5 * GB    # at or above this, severity is CRITICAL
    target_partition_bytes: int = 128 * MB     # ideal shuffle partition size


def _format_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


class SpillAnalyzer:
    """Flags stages whose tasks spilled significant data to disk."""

    rule_id: str = "DISK_SPILL"

    def __init__(self, config: SpillConfig | None = None) -> None:
        self._config = config or SpillConfig()

    def analyze(self, app: SparkApplication) -> list[Finding]:
        findings = []
        for stage in app.stages.values():
            finding = self._analyze_stage(stage)
            if finding is not None:
                findings.append(finding)
        return findings

    def _analyze_stage(self, stage: Stage) -> Finding | None:
        cfg = self._config
        total_disk = sum(t.disk_spilled_bytes for t in stage.tasks)
        if total_disk < cfg.min_disk_spill_bytes:
            return None

        total_memory = sum(t.memory_spilled_bytes for t in stage.tasks)
        total_shuffle_read = sum(t.shuffle_read_bytes for t in stage.tasks)
        spilling_tasks = [t for t in stage.tasks if t.disk_spilled_bytes > 0]
        severity = (
            Severity.CRITICAL if total_disk >= cfg.critical_disk_spill_bytes else Severity.WARNING
        )

        evidence = Evidence(
            description=(
                f"Stage {stage.stage_id}: {len(spilling_tasks)} of {len(stage.tasks)} tasks "
                f"spilled {_format_bytes(total_disk)} to disk "
                f"({_format_bytes(total_memory)} in memory before serialization)"
            ),
            metrics={
                "task_count": len(stage.tasks),
                "spilling_task_count": len(spilling_tasks),
                "total_disk_spilled_bytes": total_disk,
                "total_memory_spilled_bytes": total_memory,
                "max_task_disk_spilled_bytes": max(t.disk_spilled_bytes for t in spilling_tasks),
                "median_task_disk_spilled_bytes": round(
                    median(t.disk_spilled_bytes for t in spilling_tasks)
                ),
                "total_shuffle_read_bytes": total_shuffle_read,
            },
        )

        recommendations = []
        if total_shuffle_read > 0:
            # More, smaller partitions means each task needs less memory.
            suggested = max(
                stage.num_tasks * 2,
                math.ceil(total_shuffle_read / cfg.target_partition_bytes),
            )
            recommendations.append(
                Recommendation(
                    action=(
                        "Increase shuffle partitions so each task handles less data. "
                        "If only a few tasks spill, fix data skew first, because more "
                        "partitions will not help a single oversized key."
                    ),
                    config_changes={"spark.sql.shuffle.partitions": str(suggested)},
                )
            )
        recommendations.append(
            Recommendation(
                action=(
                    "Give each task more memory: raise executor memory, or reduce "
                    "cores per executor so fewer tasks share the same memory."
                ),
                config_changes={},
            )
        )

        return Finding(
            rule_id=self.rule_id,
            title="Disk spill: tasks ran out of memory and wrote to disk",
            severity=severity,
            stage_ids=(stage.stage_id,),
            evidence=(evidence,),
            recommendations=tuple(recommendations),
        )
