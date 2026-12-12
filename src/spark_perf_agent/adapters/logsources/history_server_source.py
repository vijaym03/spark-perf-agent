from __future__ import annotations

from spark_perf_agent.domain.models import SparkApplication

class HistoryServerSource:
    """Implements the LogSource port by reading from a Spark History Server.
    """

    def load(self, location: str) -> SparkApplication:
        raise NotImplementedError("HistoryServerSource is not implemented yet")