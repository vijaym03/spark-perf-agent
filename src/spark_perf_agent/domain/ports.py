from __future__ import annotations

from typing import Protocol

from .findings import Finding
from .models import SparkApplication


class LogSource(Protocol):
    """Loads a Spark application from any origin (file, S3, GCS, History Server)."""
    def load(self, location: str) -> SparkApplication: ...


class Analyzer(Protocol):
    """One rule = one analyzer. Pure function of the application model."""
    rule_id: str
    def analyze(self, app: SparkApplication) -> list[Finding]: ...