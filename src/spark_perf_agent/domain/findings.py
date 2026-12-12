from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class Severity(str, Enum):
    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"


@dataclass(frozen=True)
class Evidence:
    description: str
    metrics: dict[str, float | int | str] = field(default_factory=dict)


@dataclass(frozen=True)
class Recommendation:
    action: str
    config_changes: dict[str, str] = field(default_factory=dict)
    code_hint: str | None = None


@dataclass(frozen=True)
class Finding:
    rule_id: str
    title: str
    severity: Severity
    stage_ids: tuple[int, ...]
    evidence: tuple[Evidence, ...]
    recommendations: tuple[Recommendation, ...] = ()