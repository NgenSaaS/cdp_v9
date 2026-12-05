"""Dagster resource for CDP pipelines.

    from cdp_orchestration.dagster import CdpResource

    @asset
    def orders(cdp: CdpResource):
        return cdp.run("/opt/cdp/pipelines/orders-nightly.yaml")

    defs = Definitions(assets=[orders], resources={"cdp": CdpResource()})

An unavailable source or target, or a busy lease (exit codes 4 and 6),
raises RetryRequested, which follows the op's retry policy. Other failures
raise Failure, with the diagnostics as metadata. Each run's report is
returned and also logged as metadata.
"""

from __future__ import annotations

from typing import Any, Dict, Mapping, Optional

from dagster import ConfigurableResource, Failure, MetadataValue, RetryRequested

from .runner import CdpRunError, run_pipeline


class CdpResource(ConfigurableResource):
    cli: str = "pipeline-cli"
    cwd: Optional[str] = None
    env: Dict[str, str] = {}
    max_retries: int = 3
    retry_seconds: int = 300

    def run(
        self,
        pipeline: str,
        backfill: Optional[Mapping[str, str]] = None,
        timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        try:
            result = run_pipeline(
                pipeline,
                cli=self.cli,
                backfill=backfill,
                env=self.env,
                cwd=self.cwd,
                timeout=timeout,
            )
        except CdpRunError as error:
            if error.retryable:
                raise RetryRequested(
                    max_retries=self.max_retries, seconds_to_wait=self.retry_seconds
                ) from error
            raise Failure(
                description=str(error),
                metadata={
                    "exit_code": error.exit_code,
                    "diagnostics": MetadataValue.json(error.diagnostics),
                },
            ) from error
        return result.raw
