"""CI turns pytest failures into annotations (.github/scripts/pytest_annotations.py)."""

import importlib.util
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
SCRIPT = REPO / ".github" / "scripts" / "pytest_annotations.py"

spec = importlib.util.spec_from_file_location("pytest_annotations", SCRIPT)
assert spec and spec.loader
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


def test_failed_and_error_lines_become_error_annotations() -> None:
    out = mod.annotations(
        [
            "........F.\n",
            "FAILED tests/test_half_open.py::test_lease[a,b] - AssertionError: assert 1 == 2\n",
            "ERROR tests/test_x.py::test_y - redis.exceptions.ConnectionError: 100% down\n",
            "SKIPPED [1] tests/test_report_page.py:108: node not installed\n",
            "1 failed, 431 passed in 23.06s\n",
        ]
    )
    assert out == [
        "::error file=tests/test_half_open.py,"
        "title=FAILED tests/test_half_open.py%3A%3Atest_lease[a%2Cb]"
        "::FAILED tests/test_half_open.py::test_lease[a,b] - AssertionError: assert 1 == 2",
        "::error file=tests/test_x.py,title=ERROR tests/test_x.py%3A%3Atest_y"
        "::ERROR tests/test_x.py::test_y - redis.exceptions.ConnectionError: 100%25 down",
    ]


def test_a_clean_run_gives_none() -> None:
    assert mod.annotations(["....\n", "4 passed in 0.1s\n"]) == []


def test_it_reads_real_pytest_output(tmp_path: Path) -> None:
    """Run pytest, as CI does, on a file with a failing test, and annotate its output."""
    (tmp_path / "test_sample.py").write_text(
        "def test_ok():\n    pass\n\ndef test_broken():\n    assert 1 == 2\n"
    )
    run = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "-rsfE",
            "-p",
            "no:cacheprovider",
            "-p",
            "no:randomly",
            "test_sample.py",
        ],
        cwd=tmp_path,
        capture_output=True,
        encoding="utf-8",
        timeout=120,
    )
    assert run.returncode == 1
    (tmp_path / "pytest.out").write_text(run.stdout, encoding="utf-8")
    result = subprocess.run(
        [sys.executable, str(SCRIPT), "pytest.out"],
        cwd=tmp_path,
        capture_output=True,
        encoding="utf-8",
        check=True,
    )
    assert result.stdout.splitlines() == [
        "::error file=test_sample.py,title=FAILED test_sample.py%3A%3Atest_broken"
        "::FAILED test_sample.py::test_broken - assert 1 == 2"
    ]
