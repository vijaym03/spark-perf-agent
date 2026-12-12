
import pytest

from spark_perf_agent.adapters.logsources.history_server_source import HistoryServerSource


def test_load_not_implemented():
    source = HistoryServerSource()
    with pytest.raises(NotImplementedError):
        source.load("some_location")