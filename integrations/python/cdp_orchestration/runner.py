"""Calls `pipeline-cli run --json` and interprets its stable exit codes.

| Code | Meaning | `retryable` |
| --- | --- | --- |
| 0 | succeeded | - |
| 1 | internal or unclassified failure | False |
| 2 | command-line usage error | False |
| 3 | invalid pipeline, configuration or secret | False |
| 4 | a source, target or service is unavailable | True |
| 5 | data rejected (quality, reconciliation, schema drift) | False |
| 6 | another run of the pipeline holds the lease | True |
"""

from __future__ import annotations

import json
import os
import subprocess
from dataclasses import dataclass, field
from typing import Any, Dict, List, Mapping, Optional, Sequence

SUCCESS, INTERNAL, USAGE, INVALID, UNAVAILABLE, DATA_REJECTED, BUSY = range(7)
RETRYABLE = frozenset({UNAVAILABLE, BUSY})
MEANING = {
    INTERNAL: "internal or unclassified failure",
    USAGE: "command-line usage error",
    INVALID: "invalid pipeline, configuration or secret",
    UNAVAILABLE: "a source, target or service is unavailable",
    DATA_REJECTED: "data rejected by a quality rule, reconciliation or schema drift",
    BUSY: "another run of this pipeline holds the lease",
}


@dataclass
class RunResult:
    """A successful run, as `pipeline-cli run --json` reports it."""

    run_id: str
    rows_read: int
    rows_written: int
    rows_affected: int
    quarantined: int
    checkpoint: Optional[str]
    evidence: Optional[str]
    raw: Dict[str, Any] = field(default_factory=dict)


class CdpRunError(Exception):
    """A failed run. `retryable` is True when trying again later can succeed."""

    def __init__(self, exit_code: int, diagnostics: List[Dict[str, Any]], detail: str = ""):
        self.exit_code = exit_code
        self.diagnostics = diagnostics
        self.retryable = exit_code in RETRYABLE
        first = next((d for d in diagnostics if d.get("severity") == "error"), None)
        summary = f"{first['code']}: {first['message']}" if first else detail.strip()[-500:]
        meaning = MEANING.get(exit_code, "unknown exit code")
        super().__init__(f"pipeline-cli exited {exit_code} ({meaning}): {summary}")


def command(
    pipeline: str,
    cli: str = "pipeline-cli",
    backfill: Optional[Mapping[str, str]] = None,
) -> List[str]:
    """The pipeline-cli command line for a run or a backfill."""
    if backfill:
        args = [cli, "backfill", pipeline, "--from", str(backfill["from"])]
        if backfill.get("to") is not None:
            args += ["--to", str(backfill["to"])]
        return args + ["--json"]
    return [cli, "run", pipeline, "--json"]


def run_pipeline(
    pipeline: str,
    cli: str = "pipeline-cli",
    backfill: Optional[Mapping[str, str]] = None,
    env: Optional[Mapping[str, str]] = None,
    cwd: Optional[str] = None,
    timeout: Optional[float] = None,
    extra_args: Sequence[str] = (),
) -> RunResult:
    """Runs one pipeline; raises CdpRunError when it fails.

    `env` is added to the current environment, so secrets the orchestrator
    holds (CDP_SECRET_*, CDP_STATE_URL, ...) reach the run without being
    written anywhere.
    """
    environment = dict(os.environ)
    environment.update(env or {})
    args = command(pipeline, cli, backfill) + list(extra_args)
    completed = subprocess.run(
        args,
        cwd=cwd,
        env=environment,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    report: Dict[str, Any] = {}
    for line in reversed(completed.stdout.strip().splitlines()):
        try:
            report = json.loads(line)
            break
        except json.JSONDecodeError:
            continue
    if completed.returncode != SUCCESS:
        raise CdpRunError(
            completed.returncode,
            report.get("diagnostics", []),
            completed.stderr or completed.stdout,
        )
    if report.get("status") != "succeeded":
        raise CdpRunError(INTERNAL, [], "pipeline-cli printed no JSON report")
    return RunResult(
        run_id=report["run_id"],
        rows_read=report["rows_read"],
        rows_written=report["rows_written"],
        rows_affected=report["rows_affected"],
        quarantined=report["quarantined"],
        checkpoint=report.get("checkpoint"),
        evidence=report.get("evidence"),
        raw=report,
    )
