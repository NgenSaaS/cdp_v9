"""The Airflow operator and the Dagster resource map failures to their
scheduler's retry semantics. Minimal stand-ins for both frameworks keep the
test free of their (large) installations."""

import sys
import types
import unittest
from unittest import mock

from cdp_orchestration.runner import CdpRunError, RunResult


def _install_stubs():
    airflow = types.ModuleType("airflow")
    exceptions = types.ModuleType("airflow.exceptions")
    models = types.ModuleType("airflow.models")

    class AirflowException(Exception):
        pass

    class AirflowFailException(AirflowException):
        pass

    class BaseOperator:
        def __init__(self, **kwargs):
            self.task_id = kwargs.get("task_id")
            self.log = mock.Mock()

    exceptions.AirflowException = AirflowException
    exceptions.AirflowFailException = AirflowFailException
    models.BaseOperator = BaseOperator
    sys.modules.update({"airflow": airflow, "airflow.exceptions": exceptions, "airflow.models": models})

    dagster = types.ModuleType("dagster")

    class ConfigurableResource:
        def __init__(self, **kwargs):
            for key, value in kwargs.items():
                setattr(self, key, value)

    class Failure(Exception):
        def __init__(self, description=None, metadata=None):
            super().__init__(description)
            self.metadata = metadata

    class RetryRequested(Exception):
        def __init__(self, max_retries=1, seconds_to_wait=None):
            super().__init__()
            self.max_retries = max_retries
            self.seconds_to_wait = seconds_to_wait

    dagster.ConfigurableResource = ConfigurableResource
    dagster.Failure = Failure
    dagster.RetryRequested = RetryRequested
    dagster.MetadataValue = types.SimpleNamespace(json=lambda value: value)
    sys.modules["dagster"] = dagster


_install_stubs()
from cdp_orchestration import airflow as cdp_airflow  # noqa: E402
from cdp_orchestration import dagster as cdp_dagster  # noqa: E402

OK = RunResult("r1", 2, 2, 2, 0, None, "/ev/r1", raw={"status": "succeeded", "run_id": "r1"})
DIAG = [{"code": "PLAT-QUAL-001", "severity": "error", "message": "rule failed"}]


class AirflowTest(unittest.TestCase):
    def operator(self, **kwargs):
        return cdp_airflow.CdpRunOperator(task_id="load", pipeline="p.yaml", **kwargs)

    def test_success_returns_the_report_for_xcom(self):
        with mock.patch.object(cdp_airflow, "run_pipeline", return_value=OK) as run:
            self.assertEqual(self.operator(backfill={"from": "1"}).execute({}), OK.raw)
        self.assertEqual(run.call_args.kwargs["backfill"], {"from": "1"})

    def test_unavailable_retries_and_rejected_data_fails(self):
        exceptions = sys.modules["airflow.exceptions"]
        with mock.patch.object(cdp_airflow, "run_pipeline", side_effect=CdpRunError(4, [])):
            with self.assertRaises(exceptions.AirflowException) as caught:
                self.operator().execute({})
            self.assertNotIsInstance(caught.exception, exceptions.AirflowFailException)
        with mock.patch.object(cdp_airflow, "run_pipeline", side_effect=CdpRunError(5, DIAG)):
            with self.assertRaises(exceptions.AirflowFailException) as caught:
                self.operator().execute({})
            self.assertIn("PLAT-QUAL-001", str(caught.exception))


class DagsterTest(unittest.TestCase):
    def test_success_retry_and_failure(self):
        dagster = sys.modules["dagster"]
        resource = cdp_dagster.CdpResource(cli="pipeline-cli", cwd=None, env={}, max_retries=2, retry_seconds=60)
        with mock.patch.object(cdp_dagster, "run_pipeline", return_value=OK):
            self.assertEqual(resource.run("p.yaml"), OK.raw)
        with mock.patch.object(cdp_dagster, "run_pipeline", side_effect=CdpRunError(6, [])):
            with self.assertRaises(dagster.RetryRequested) as caught:
                resource.run("p.yaml")
            self.assertEqual((caught.exception.max_retries, caught.exception.seconds_to_wait), (2, 60))
        with mock.patch.object(cdp_dagster, "run_pipeline", side_effect=CdpRunError(3, DIAG)):
            with self.assertRaises(dagster.Failure) as caught:
                resource.run("p.yaml")
            self.assertEqual(caught.exception.metadata["exit_code"], 3)


if __name__ == "__main__":
    unittest.main()
