from __future__ import annotations

from dataclasses import dataclass
from statistics import median

from spark_perf_agent.domain.findings import (
    Evidence,
    Finding,
    Recommendation,
    Severity,
)
from spark_perf_agent.domain.models import SparkApplication, Stage


@dataclass(frozen=True)
class SkewConfig:
    min_tasks: int = 4                    # need enough tasks for a median to mean something
    ratio_threshold: float = 3.0          # slowest task vs median task
    critical_ratio: float = 10.0          # at or above this, severity becomes CRITICAL
    min_max_duration_ms: int = 10_000     # ignore stages whose slowest task is quick anyway


class DataSkewAnalyzer:
    """Flags stages where one task runs far longer than the typical task."""

    rule_id: str = "DATA_SKEW"

    def __init__(self, config: SkewConfig | None = None) -> None:
        self._config = config or SkewConfig()

    def analyze(self, app: SparkApplication) -> list[Finding]:
        findings = []
        for stage in app.stages.values():
            finding = self._analyze_stage(stage)
            if finding is not None:
                findings.append(finding)
        return findings

    def _analyze_stage(self, stage: Stage) -> Finding | None:
        cfg = self._config
        tasks = [t for t in stage.tasks if not t.failed]
        if len(tasks) < cfg.min_tasks:
            return None

        durations = [t.duration_ms for t in tasks]
        median_ms = max(median(durations), 1)  # avoid dividing by zero
        slowest = max(tasks, key=lambda t: t.duration_ms)
        ratio = slowest.duration_ms / median_ms

        if ratio < cfg.ratio_threshold or slowest.duration_ms < cfg.min_max_duration_ms:
            return None

        median_read = median(t.shuffle_read_bytes for t in tasks)
        severity = Severity.CRITICAL if ratio >= cfg.critical_ratio else Severity.WARNING

        evidence = Evidence(
            description=(
                f"Stage {stage.stage_id}: slowest task took {slowest.duration_ms} ms, "
                f"{ratio:.1f}x the median of {median_ms:.0f} ms"
            ),
            metrics={
                "task_count": len(tasks),
                "median_task_ms": round(median_ms),
                "max_task_ms": slowest.duration_ms,
                "skew_ratio": round(ratio, 2),
                "potential_saving_ms": round(slowest.duration_ms - median_ms),
                "slowest_task_id": slowest.task_id,
                "slowest_task_shuffle_read_bytes": slowest.shuffle_read_bytes,
                "median_task_shuffle_read_bytes": round(median_read),
            },
        )

        recommendations = (
            Recommendation(
                action="Enable Adaptive Query Execution skew-join handling",
                config_changes={
                    "spark.sql.adaptive.enabled": "true",
                    "spark.sql.adaptive.skewJoin.enabled": "true",
                },
            ),
            Recommendation(
                action="Spread the hot key (salting) or repartition on a more even key",
                code_hint=(
                    "Add a random salt column to the skewed side's join key, or "
                    "broadcast the small side with broadcast(small_df) if it fits in memory."
                ),
            ),
        )

        return Finding(
            rule_id=self.rule_id,
            title="Data skew: one task is far slower than the rest",
            severity=severity,
            stage_ids=(stage.stage_id,),
            evidence=(evidence,),
            recommendations=recommendations,
        )
