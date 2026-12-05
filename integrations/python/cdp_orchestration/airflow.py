"""Airflow operator for CDP pipelines.

    from cdp_orchestration.airflow import CdpRunOperator

    load_orders = CdpRunOperator(
        task_id="load_orders",
        pipeline="/opt/cdp/pipelines/orders-nightly.yaml",
        env={"CDP_STATE_URL": "{{ conn.cdp_state.get_uri() }}"},
        retries=3,
    )

An unavailable source or target, or a busy lease (exit codes 4 and 6),
raises AirflowException, so the task's `retries` apply. An invalid pipeline,
rejected data or an internal error (1, 2, 3 and 5) raises
AirflowFailException and fails the task at once. The run report is the
task's return value (XCom), and `backfill={"from": ..., "to": ...}` runs
`pipeline-cli backfill`. `pipeline`, `backfill` and `env` are templated.
"""

from __future__ import annotations

from typing import Any, Dict, Mapping, Optional, Sequence

from airflow.exceptions import AirflowException, AirflowFailException
from airflow.models import BaseOperator

from .runner import CdpRunError, run_pipeline


class CdpRunOperator(BaseOperator):
    template_fields: Sequence[str] = ("pipeline", "backfill", "env")
    ui_color = "#e8f1fb"

    def __init__(
        self,
        *,
        pipeline: str,
        cli: str = "pipeline-cli",
        backfill: Optional[Mapping[str, str]] = None,
        env: Optional[Mapping[str, str]] = None,
        cwd: Optional[str] = None,
        run_timeout: Optional[float] = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.pipeline = pipeline
        self.cli = cli
        self.backfill = dict(backfill) if backfill else None
        self.env = dict(env or {})
        self.cwd = cwd
        self.run_timeout = run_timeout

    def execute(self, context: Any) -> Dict[str, Any]:
        try:
            result = run_pipeline(
                self.pipeline,
                cli=self.cli,
                backfill=self.backfill,
                env=self.env,
                cwd=self.cwd,
                timeout=self.run_timeout,
            )
        except CdpRunError as error:
            if error.retryable:
                raise AirflowException(str(error)) from error
            raise AirflowFailException(str(error)) from error
        self.log.info(
            "CDP run %s: %s rows read, %s written; evidence %s",
            result.run_id,
            result.rows_read,
            result.rows_written,
            result.evidence,
        )
        return result.raw
