from __future__ import annotations

from pathlib import Path
from typing import Annotated

import typer
from rich.console import Console

from spark_perf_agent.adapters.logsources.event_log_source import EventLogSource
from spark_perf_agent.application.analyze_application import (
    AnalysisResult,
    AnalyzeApplication,
)
from spark_perf_agent.application.analyzers.data_skew import (
    DataSkewAnalyzer,
    SkewConfig,
)
from spark_perf_agent.application.analyzers.disk_spill import SpillAnalyzer
from spark_perf_agent.domain.findings import Severity

app = typer.Typer(help="Diagnose slow Spark jobs from event logs.")
console = Console()

_STYLES = {Severity.CRITICAL: "bold red", Severity.WARNING: "yellow", Severity.INFO: "cyan"}


@app.callback()
def main() -> None:
    """Spark performance diagnosis tool."""


@app.command()
def analyze(
    log_path: Annotated[Path, typer.Argument(exists=True, help="Event log file or rolling log folder")],
    min_skew_duration_ms: Annotated[
        int, typer.Option(help="Ignore skew unless the slowest task runs at least this long")
    ] = 10_000,
) -> None:
    """Analyze a Spark event log and print findings."""
    # Composition root: the one place where concrete classes are chosen and wired together.
    use_case = AnalyzeApplication(
        source=EventLogSource(),
        analyzers=[
            DataSkewAnalyzer(SkewConfig(min_max_duration_ms=min_skew_duration_ms)),
            SpillAnalyzer(),
        ],
    )
    _print_result(use_case.run(str(log_path)))


def _print_result(result: AnalysisResult) -> None:
    spark_app = result.application
    console.print(
        f"[bold]{spark_app.name}[/bold] ({spark_app.app_id}): "
        f"{len(spark_app.jobs)} jobs, {len(spark_app.stages)} stages"
    )
    if not result.findings:
        console.print("[green]No performance issues detected.[/green]")

    for finding in result.findings:
        style = _STYLES[finding.severity]
        stages = ", ".join(str(s) for s in finding.stage_ids)
        console.print(f"\n[{style}]{finding.severity.value.upper()}[/{style}] {finding.title} (stages: {stages})")
        for evidence in finding.evidence:
            console.print(f"  Evidence: {evidence.description}")
        for rec in finding.recommendations:
            console.print(f"  -> {rec.action}")
            for key, value in rec.config_changes.items():
                console.print(f"       {key}={value}", markup=False)
            if rec.code_hint:
                console.print(f"       {rec.code_hint}")

    for error in result.errors:
        console.print(f"[red]Analyzer error:[/red] {error}")


if __name__ == "__main__":
    app()
