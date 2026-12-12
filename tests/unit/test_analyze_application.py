from spark_perf_agent.application.analyze_application import AnalyzeApplication
from spark_perf_agent.domain.findings import Finding, Severity
from spark_perf_agent.domain.models import SparkApplication


class FakeSource:
    def load(self, location: str) -> SparkApplication:
        return SparkApplication(app_id="fake", name="fake")


class StubAnalyzer:
    def __init__(self, rule_id: str, findings: list[Finding]) -> None:
        self.rule_id = rule_id
        self._findings = findings

    def analyze(self, app: SparkApplication) -> list[Finding]:
        return self._findings


class BrokenAnalyzer:
    rule_id = "BROKEN"

    def analyze(self, app: SparkApplication) -> list[Finding]:
        raise RuntimeError("boom")


def finding(severity: Severity, stage_id: int) -> Finding:
    return Finding("RULE", "title", severity, (stage_id,), ())


def test_findings_are_sorted_most_severe_first():
    analyzers = [
        StubAnalyzer("A", [finding(Severity.WARNING, 1)]),
        StubAnalyzer("B", [finding(Severity.CRITICAL, 2)]),
    ]

    result = AnalyzeApplication(FakeSource(), analyzers).run("anywhere")

    assert [f.severity for f in result.findings] == [Severity.CRITICAL, Severity.WARNING]


def test_a_failing_analyzer_does_not_hide_other_findings():
    analyzers = [BrokenAnalyzer(), StubAnalyzer("A", [finding(Severity.WARNING, 1)])]

    result = AnalyzeApplication(FakeSource(), analyzers).run("anywhere")

    assert len(result.findings) == 1
    assert len(result.errors) == 1
    assert "BROKEN" in result.errors[0]
