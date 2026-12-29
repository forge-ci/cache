#!/usr/bin/env python3
"""Typed CI job-decision planner for `.github/workflows/ci.yml` (GEN-043f/g).

Runs inside the Stage-1 `verify` job after `ci-lint local-gate verify` and emits
a single compact JSON `plan` output consumed by downstream lint jobs via
`fromJSON(needs.verify.outputs.plan).<field>`.
"""

# pyright: strict

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TypedDict

_TRUTHY_SKIP = "true"


class CacheCiPlanWire(TypedDict):
    """JSON wire representation of `CacheCiPlan`."""

    run_python_lint: bool
    run_rust_lint: bool
    summary: str


@dataclass(frozen=True)
class CacheCiPlan:
    """Typed Stage-1 CI plan contract bound via `# ci-plan:`."""

    run_python_lint: bool
    run_rust_lint: bool
    summary: str

    def to_wire(self) -> CacheCiPlanWire:
        """Convert to a typed wire dictionary for JSON serialization."""
        return {
            "run_python_lint": self.run_python_lint,
            "run_rust_lint": self.run_rust_lint,
            "summary": self.summary,
        }

    def to_json(self) -> str:
        """Serialize the plan to compact single-line JSON for `GITHUB_OUTPUT`."""
        return json.dumps(self.to_wire(), separators=(",", ":"), sort_keys=True)


def parse_bool_flag(raw: str) -> bool:
    """Parse a strict `'true'` flag (fail-closed: anything else is `False`)."""
    return raw.strip().lower() == _TRUTHY_SKIP


def build_plan(
    *,
    skip_python_lint: str,
    skip_rust_lint: str,
    attested: str,
    trusted: str,
) -> CacheCiPlan:
    """Compute fail-safe boolean lint decisions from `local-gate verify` outputs."""
    run_python_lint = not parse_bool_flag(skip_python_lint)
    run_rust_lint = not parse_bool_flag(skip_rust_lint)
    attested_flag = parse_bool_flag(attested)
    trusted_flag = parse_bool_flag(trusted)
    summary = (
        f"attested={attested_flag} trusted={trusted_flag} "
        f"run_python_lint={run_python_lint} run_rust_lint={run_rust_lint}"
    )
    return CacheCiPlan(
        run_python_lint=run_python_lint,
        run_rust_lint=run_rust_lint,
        summary=summary,
    )


def write_github_output(output_path: Path, plan: CacheCiPlan) -> None:
    """Append `plan=<json>` to a GitHub Actions `GITHUB_OUTPUT` file."""
    with output_path.open("a", encoding="utf-8") as handle:
        handle.write(f"plan={plan.to_json()}\n")


def _parse_args(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--skip-python-lint", default="")
    parser.add_argument("--skip-rust-lint", default="")
    parser.add_argument("--attested", default="")
    parser.add_argument("--trusted", default="")
    parser.add_argument("--github-output", default="")
    return parser.parse_args(list(argv))


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(sys.argv[1:] if argv is None else argv)
    plan = build_plan(
        skip_python_lint=str(args.skip_python_lint),
        skip_rust_lint=str(args.skip_rust_lint),
        attested=str(args.attested),
        trusted=str(args.trusted),
    )
    github_output = str(args.github_output).strip()
    if github_output:
        write_github_output(Path(github_output), plan)
    print(plan.to_json())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
