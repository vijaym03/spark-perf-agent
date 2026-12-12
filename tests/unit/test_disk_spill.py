from spark_perf_agent.application.analyzers.disk_spill import GB, MB, SpillAnalyzer
from spark_perf_agent.domain.findings import Severity
from spark_perf_agent.domain.models import SparkApplication, Stage, TaskMetrics


def make_app(task_count: int, disk_spill: int, shuffle_read: int = 0) -> SparkApplication:
    app = SparkApplication(app_id="test", name="test")
    stage = Stage(1, 0, "stage 1", task_count)
    stage.tasks = [
        TaskMetrics(
            task_id=i,
            stage_id=1,
            executor_id="1",
            duration_ms=1000,
            disk_spilled_bytes=disk_spill,
            memory_spilled_bytes=disk_spill * 3,
            shuffle_read_bytes=shuffle_read,
        )
        for i in range(task_count)
    ]
    app.stages[1] = stage
    return app


def test_flags_heavy_spill_as_warning():
    findings = SpillAnalyzer().analyze(make_app(4, 600 * MB))  # 2.4 GB total

    assert len(findings) == 1
    assert findings[0].severity == Severity.WARNING


def test_very_heavy_spill_is_critical():
    findings = SpillAnalyzer().analyze(make_app(4, 2 * GB))  # 8 GB total

    assert findings[0].severity == Severity.CRITICAL


def test_ignores_small_spill():
    assert SpillAnalyzer().analyze(make_app(4, 10 * MB)) == []


def test_suggests_partition_count_from_shuffle_volume():
    # 4 tasks x 1 GB shuffle read = 4 GB; at 128 MB per partition that is 32 partitions
    findings = SpillAnalyzer().analyze(make_app(4, 600 * MB, shuffle_read=1 * GB))

    config = findings[0].recommendations[0].config_changes
    assert config["spark.sql.shuffle.partitions"] == "32"
