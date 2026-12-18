"""CLAUDE.md's pre-commit command runs every lint step CI runs, so a commit that passes
it locally doesn't fail CI on lint (ruff format --check once did)."""

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent


def ci_ruff_steps() -> list[str]:
    ci = (REPO_ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    return re.findall(r"^\s*- run: (ruff [^\n]+?)\s*$", ci, flags=re.MULTILINE)


def precommit_command() -> str:
    text = (REPO_ROOT / "CLAUDE.md").read_text(encoding="utf-8")
    (line,) = [ln for ln in text.splitlines() if "before committing" in ln]
    (command,) = re.findall(r"`([^`]+)`", line)
    return command


def test_ci_has_ruff_steps() -> None:
    assert ci_ruff_steps() == ["ruff check .", "ruff format --check ."]


def test_the_precommit_command_runs_each_ci_lint_step() -> None:
    steps = [s.strip() for s in precommit_command().split("&&")]
    for step in ci_ruff_steps():
        assert step in steps, f"CLAUDE.md's pre-commit command lacks `{step}`"
    assert steps[-1] == "pytest"
