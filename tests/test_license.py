"""The project is MIT-licensed, and the package and image carry the license."""

import re
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def test_the_license_file_is_mit() -> None:
    text = (ROOT / "LICENSE").read_text(encoding="utf-8")
    assert text.startswith("MIT License\n")
    assert re.search(r"^Copyright \(c\) \d{4} \S", text, flags=re.MULTILINE)


def test_pyproject_declares_it() -> None:
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["project"]["license"] == "MIT"
    assert pyproject["project"]["license-files"] == ["LICENSE"]
    # The SPDX string form needs setuptools 77; older ones reject it.
    assert "setuptools>=77" in pyproject["build-system"]["requires"][0]


def test_the_image_build_copies_it() -> None:
    # license-files makes the build fail without LICENSE in the build directory.
    dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    copy = next(line for line in dockerfile.splitlines() if "pyproject.toml" in line)
    assert copy.startswith("COPY ") and "LICENSE" in copy.split()
