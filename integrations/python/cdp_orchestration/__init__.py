"""Run CDP pipelines from external orchestrators (E9-5).

`runner.run_pipeline` calls `pipeline-cli run --json` and turns its stable
exit codes into a result or a classified error. `airflow.CdpRunOperator` and
`dagster.CdpResource` wrap it for those schedulers. Neither scheduler is a
dependency of the runner itself.
"""

from .runner import CdpRunError, RunResult, run_pipeline

__all__ = ["CdpRunError", "RunResult", "run_pipeline"]
