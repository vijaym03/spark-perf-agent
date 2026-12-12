from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from spark_perf_agent.domain.findings import Finding, Severity
from spark_perf_agent.domain.models import SparkApplication
from spark_perf_agent.domain.ports import Analyzer, LogSource

_SEVERITY_ORDER = {Severity.CRITICAL: 0, Severity.WARNING: 1, Severity.INFO: 2}


@dataclass(frozen=True)
class AnalysisResult:
    application: SparkApplication
    findings: tuple[Finding, ...]
    errors: tuple[str, ...] = ()


class AnalyzeApplication:
    """Use case: load a Spark application, run every analyzer, return sorted findings."""

    def __init__(self, source: LogSource, analyzers: Sequence[Analyzer]) -> None:
        self._source = source
        self._analyzers = list(analyzers)

    def run(self, location: str) -> AnalysisResult:
        app = self._source.load(location)
        findings: list[Finding] = []
        errors: list[str] = []

        for analyzer in self._analyzers:
            try:
                findings.extend(analyzer.analyze(app))
            except Exception as exc:  # noqa: BLE001 - one buggy rule must not hide the others
                errors.append(f"{analyzer.rule_id} failed: {exc}")

        findings.sort(key=lambda f: (_SEVERITY_ORDER[f.severity], f.stage_ids))
        return AnalysisResult(app, tuple(findings), tuple(errors))
