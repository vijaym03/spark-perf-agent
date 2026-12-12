from pathlib import Path

import pytest

from spark_perf_agent.adapters.logsources.event_log_source import EventLogSource
from spark_perf_agent.application.analyzers.data_skew import (
    DataSkewAnalyzer,
    SkewConfig,
)
from spark_perf_agent.domain.findings import Severity
from spark_perf_agent.domain.models import SparkApplication, Stage, TaskMetrics

SAMPLES = Path(__file__).resolve().parents[2] / "samples"
BASELINE_LOGS = sorted(SAMPLES.glob("eventlog_v2_*"))
SKEW_JOIN_LOGS = sorted((SAMPLES / "skew_join").glob("eventlog_v2_*"))

# The sample logs are tiny, so lower the duration floor to exercise the ratio logic.
SMALL_DATA_CONFIG = SkewConfig(min_max_duration_ms=500)


def make_app(durations_by_stage: dict[int, list[int]]) -> SparkApplication:
    app = SparkApplication(app_id="test", name="test")
    for stage_id, durations in durations_by_stage.items():
        stage = Stage(stage_id, 0, f"stage {stage_id}", len(durations))
        stage.tasks = [
            TaskMetrics(task_id=i, stage_id=stage_id, executor_id="1", duration_ms=d)
            for i, d in enumerate(durations)
        ]
        app.stages[stage_id] = stage
    return app


def test_flags_clearly_skewed_stage():
    app = make_app({1: [1000] * 7 + [60000]})

    findings = DataSkewAnalyzer().analyze(app)

    assert len(findings) == 1
    assert findings[0].stage_ids == (1,)
    assert findings[0].severity == Severity.CRITICAL


def test_ignores_balanced_stage():
    assert DataSkewAnalyzer().analyze(make_app({1: [1000] * 8})) == []


def test_ignores_high_ratio_when_tasks_are_quick():
    # 10x ratio, but the slowest task is only 100 ms: not worth reporting
    assert DataSkewAnalyzer().analyze(make_app({1: [10, 10, 10, 100]})) == []


def test_ignores_stage_with_too_few_tasks():
    assert DataSkewAnalyzer().analyze(make_app({1: [1000, 90000]})) == []


@pytest.mark.skipif(not SKEW_JOIN_LOGS, reason="skew join sample log not present")
def test_flags_skew_in_real_join_log():
    app = EventLogSource().load(str(SKEW_JOIN_LOGS[0]))

    findings = DataSkewAnalyzer(SMALL_DATA_CONFIG).analyze(app)

    assert [f.stage_ids for f in findings] == [(2,)]


@pytest.mark.skipif(not BASELINE_LOGS, reason="baseline sample log not present")
def test_stays_quiet_on_baseline_log():
    app = EventLogSource().load(str(BASELINE_LOGS[0]))

    assert DataSkewAnalyzer(SMALL_DATA_CONFIG).analyze(app) == []
