"""Releases: the tag check, the changelog section and the release workflow's shape."""

import importlib.util
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / ".github" / "scripts" / "release_notes.py"

spec = importlib.util.spec_from_file_location("release_notes", SCRIPT)
assert spec and spec.loader
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

PYPROJECT = '[project]\nname = "x"\nversion = "1.2.0"\n'
CHANGELOG = """# Changelog

## [Unreleased]
- not yet

## [1.2.0] - 2027-01-05

### Added
- the thing

## [1.1.0] - 2026-12-01
- older
"""


def test_notes_are_the_versions_section_only() -> None:
    assert mod.notes("v1.2.0", PYPROJECT, CHANGELOG) == "### Added\n- the thing\n"


def test_the_last_section_runs_to_the_end() -> None:
    assert mod.section(CHANGELOG, "1.1.0") == "- older\n"


@pytest.mark.parametrize(
    ("tag", "changelog", "reason"),
    [
        ("v1.1.0", CHANGELOG, "doesn't match pyproject.toml's version 1.2.0"),
        ("1.2.0", CHANGELOG, "doesn't match"),
        ("v1.2.0", "# Changelog\n## [1.1.0] - 2026-12-01\n- x\n", "no section for 1.2.0"),
        ("v1.2.0", "## [1.2.0]\n- x\n", "heading has no date"),
        ("v1.2.0", "## [1.2.0] - 2027-01-05\n\n## [1.1.0] - 2026-12-01\n- x\n", "is empty"),
        # A version that only starts like 1.2.0 is a different version.
        ("v1.2.0", "## [1.2.0-rc1] - 2027-01-01\n- x\n", "no section for 1.2.0"),
    ],
)
def test_a_mismatch_is_refused(tag: str, changelog: str, reason: str) -> None:
    with pytest.raises(mod.ReleaseError, match=reason):
        mod.notes(tag, PYPROJECT, changelog)


def test_the_script_exits_1_with_the_reason_on_stderr() -> None:
    done = subprocess.run(
        [sys.executable, str(SCRIPT), "v0.0.0-nope"], capture_output=True, text=True
    )
    assert done.returncode == 1
    assert done.stdout == ""
    assert "release check failed: tag v0.0.0-nope" in done.stderr


def test_the_current_version_has_release_notes() -> None:
    # Bumping pyproject.toml without a changelog entry (or the reverse) fails here, long
    # before a tag is pushed.
    version = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"][
        "version"
    ]
    done = subprocess.run(
        [sys.executable, str(SCRIPT), f"v{version}"], capture_output=True, text=True
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip()
    assert "## [Unreleased]" in (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")


def _workflow(name: str) -> dict:
    data = yaml.safe_load((ROOT / ".github" / "workflows" / name).read_text(encoding="utf-8"))
    data["on"] = data.pop(True, data.get("on"))  # YAML 1.1 reads the key `on` as true
    return data


def test_the_release_workflow_tests_before_it_publishes() -> None:
    wf = _workflow("release.yml")
    assert wf["on"] == {"push": {"tags": ["v*"]}}
    assert wf["permissions"] == {"contents": "read"}
    jobs = wf["jobs"]
    assert jobs["test"] == {"needs": "check", "uses": "./.github/workflows/ci.yml"}
    assert "workflow_call" in _workflow("ci.yml")["on"]
    publish = jobs["publish"]
    assert publish["needs"] == "test"
    assert publish["permissions"] == {"contents": "write", "packages": "write"}
    script = "\n".join(step.get("run", "") for step in publish["steps"])
    assert "release_notes.py" in script
    assert "--notes-file notes.md" in script
    assert 'docker push "$image:$version"' in script


def test_a_rerun_updates_the_release_instead_of_failing() -> None:
    steps = _workflow("release.yml")["jobs"]["publish"]["steps"]
    script = steps[-1]["run"]
    view, edit, create = (script.index(f"gh release {cmd} ") for cmd in ("view", "edit", "create"))
    assert script.lstrip().startswith('if gh release view "$GITHUB_REF_NAME"')
    assert view < edit < create
    assert "else" in script[edit:create]
    assert script.count("--notes-file notes.md") == 2
    assert "--verify-tag" in script[create:]


def test_the_check_job_runs_the_tag_check() -> None:
    steps = _workflow("release.yml")["jobs"]["check"]["steps"]
    assert any("release_notes.py" in step.get("run", "") for step in steps)
