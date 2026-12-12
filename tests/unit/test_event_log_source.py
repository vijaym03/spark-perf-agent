from pathlib import Path

import pytest

from spark_perf_agent.adapters.logsources.event_log_source import EventLogSource

SAMPLES = Path(__file__).resolve().parents[2] / "samples"
LOGS = sorted(SAMPLES.glob("eventlog_v2_*"))


@pytest.mark.skipif(not LOGS, reason="sample event log not present")
def test_parses_skew_demo_log():
    app = EventLogSource().load(str(LOGS[0]))

    assert app.name == "skew-demo"
    assert len(app.jobs) == 1
    assert all(job.succeeded for job in app.jobs.values())
    assert len(app.stages) == 3
    assert sum(len(s.tasks) for s in app.stages.values()) == 13
    assert app.executors["driver"].cores == 4