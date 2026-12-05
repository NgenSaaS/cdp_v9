"""The runner against the real pipeline-cli (CDP_CLI, or target/debug)."""

import json
import os
import shutil
import tempfile
import unittest
from pathlib import Path

from cdp_orchestration.runner import (
    BUSY, INVALID, UNAVAILABLE, CdpRunError, command, run_pipeline,
)

ROOT = Path(__file__).resolve().parents[3]
CLI = os.environ.get("CDP_CLI") or str(ROOT / "target" / "debug" / "pipeline-cli")


def pipeline(directory: Path, source: str, name: str = "orchestrated") -> str:
    path = directory / f"{name}.yaml"
    path.write_text(
        "apiVersion: platform/v2\nkind: Pipeline\n"
        f"metadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n"
        f"  source: {{ connector: csv, config: {{ path: '{source}' }} }}\n"
        f"  sink: {{ connector: parquet, config: {{ path: '{directory}/out.parquet' }} }}\n"
    )
    return str(path)


@unittest.skipUnless(Path(CLI).exists(), f"pipeline-cli not built at {CLI}")
class RunnerTest(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp(prefix="cdp-orch-"))
        self.env = {
            "CDP_STATE_DIR": str(self.dir / "state"),
            "CDP_EVIDENCE_DIR": str(self.dir / "evidence"),
        }

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_a_successful_run_returns_its_report(self):
        (self.dir / "in.csv").write_text("id,name\n1,Ada\n2,Grace\n")
        result = run_pipeline(pipeline(self.dir, f"{self.dir}/in.csv"), cli=CLI, env=self.env)
        self.assertEqual((result.rows_read, result.rows_written), (2, 2))
        self.assertTrue(result.run_id)
        self.assertTrue(Path(result.evidence).joinpath("evidence.json").exists())

    def test_a_missing_input_is_retryable(self):
        with self.assertRaises(CdpRunError) as caught:
            run_pipeline(pipeline(self.dir, f"{self.dir}/absent.csv"), cli=CLI, env=self.env)
        self.assertEqual(caught.exception.exit_code, UNAVAILABLE)
        self.assertTrue(caught.exception.retryable)
        self.assertEqual(caught.exception.diagnostics[0]["code"], "PLAT-SRC-003")

    def test_an_invalid_pipeline_is_not_retried(self):
        path = self.dir / "bad.yaml"
        path.write_text("apiVersion: platform/v2\nkind: Pipeline\nmetadata: { name: bad }\nspec: { lifecycle: sometimes }\n")
        with self.assertRaises(CdpRunError) as caught:
            run_pipeline(str(path), cli=CLI, env=self.env)
        self.assertEqual(caught.exception.exit_code, INVALID)
        self.assertFalse(caught.exception.retryable)
        self.assertIn("exited 3", str(caught.exception))


class CommandTest(unittest.TestCase):
    def test_backfill_ranges(self):
        self.assertEqual(command("p.yaml"), ["pipeline-cli", "run", "p.yaml", "--json"])
        self.assertEqual(
            command("p.yaml", "cdp", {"from": "2026-11-01", "to": "2026-12-01"}),
            ["cdp", "backfill", "p.yaml", "--from", "2026-11-01", "--to", "2026-12-01", "--json"],
        )
        self.assertEqual(command("p.yaml", backfill={"from": 5})[-2:], ["5", "--json"])
        self.assertTrue(BUSY in {4, 6})


if __name__ == "__main__":
    unittest.main()
