from spark_perf_agent.domain.models import Stage


def test_stage_duration():
    s = Stage(stage_id=1, attempt_id=0, name="s", num_tasks=1,
              submitted_ms=1000, completed_ms=4500)
    assert s.duration_ms == 3500


def test_stage_duration_unknown():
    assert Stage(1, 0, "s", 1).duration_ms is None