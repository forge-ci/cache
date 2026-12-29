"""Unit tests for `.github/scripts/ci_plan.py` (`GEN-043f`/`GEN-043g`)."""

# pyright: strict

from __future__ import annotations

import dataclasses
import importlib.util
import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import ModuleType

SCRIPT_PATH = Path(__file__).resolve().parent.parent / ".github" / "scripts" / "ci_plan.py"


def _load_ci_plan_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("cache_ci_plan", SCRIPT_PATH)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"failed to load module spec from {SCRIPT_PATH}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


_CI_PLAN = _load_ci_plan_module()


class CacheCiPlanTest(unittest.TestCase):
    def test_empty_inputs_fail_safe_to_running_both_lint_jobs(self) -> None:
        plan = _CI_PLAN.build_plan(
            skip_python_lint="",
            skip_rust_lint="",
            attested="",
            trusted="",
        )
        self.assertTrue(plan.run_python_lint)
        self.assertTrue(plan.run_rust_lint)
        self.assertIn("attested=False", plan.summary)
        self.assertIn("trusted=False", plan.summary)

    def test_skip_python_only(self) -> None:
        plan = _CI_PLAN.build_plan(
            skip_python_lint="true",
            skip_rust_lint="false",
            attested="true",
            trusted="true",
        )
        self.assertFalse(plan.run_python_lint)
        self.assertTrue(plan.run_rust_lint)

    def test_skip_rust_only(self) -> None:
        plan = _CI_PLAN.build_plan(
            skip_python_lint="false",
            skip_rust_lint="TRUE",
            attested="true",
            trusted="true",
        )
        self.assertTrue(plan.run_python_lint)
        self.assertFalse(plan.run_rust_lint)

    def test_skip_both_when_attested(self) -> None:
        plan = _CI_PLAN.build_plan(
            skip_python_lint=" true ",
            skip_rust_lint="true",
            attested="true",
            trusted="true",
        )
        self.assertFalse(plan.run_python_lint)
        self.assertFalse(plan.run_rust_lint)
        self.assertIn("attested=True trusted=True", plan.summary)

    def test_unrecognized_strings_fail_safe_to_running(self) -> None:
        plan = _CI_PLAN.build_plan(
            skip_python_lint="yes",
            skip_rust_lint="1",
            attested="maybe",
            trusted="nope",
        )
        self.assertTrue(plan.run_python_lint)
        self.assertTrue(plan.run_rust_lint)

    def test_plan_dataclass_is_frozen(self) -> None:
        plan = _CI_PLAN.build_plan(
            skip_python_lint="false",
            skip_rust_lint="false",
            attested="false",
            trusted="false",
        )
        self.assertTrue(dataclasses.is_dataclass(plan))
        with self.assertRaises(dataclasses.FrozenInstanceError):
            plan.run_python_lint = False

    def test_main_writes_compact_plan_to_github_output(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            out_file = Path(tmpdir) / "github_output.txt"
            rc = _CI_PLAN.main(
                [
                    "--skip-python-lint",
                    "true",
                    "--skip-rust-lint",
                    "false",
                    "--attested",
                    "true",
                    "--trusted",
                    "true",
                    "--github-output",
                    str(out_file),
                ]
            )
            self.assertEqual(rc, 0)
            lines = out_file.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 1)
            self.assertTrue(lines[0].startswith("plan="))
            payload = json.loads(lines[0].removeprefix("plan="))
            self.assertIs(payload["run_python_lint"], False)
            self.assertIs(payload["run_rust_lint"], True)
            self.assertIsInstance(payload["summary"], str)

    def test_workflow_gates_lint_jobs_and_keeps_gate_rust_active(self) -> None:
        workflow = (
            Path(__file__).resolve().parent.parent / ".github" / "workflows" / "ci.yml"
        ).read_text(encoding="utf-8")
        self.assertIn("if: ${{ fromJSON(needs.verify.outputs.plan).run_python_lint }}", workflow)
        self.assertIn("if: ${{ fromJSON(needs.verify.outputs.plan).run_rust_lint }}", workflow)
        gate_rust_section = workflow.split("\n  gate-rust:\n", 1)[1]
        self.assertIn("needs: [select-pool]", gate_rust_section)
        self.assertNotIn("run_rust_lint", gate_rust_section)


if __name__ == "__main__":
    unittest.main()
