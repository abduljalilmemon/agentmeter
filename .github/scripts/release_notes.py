"""Check a release tag against pyproject.toml and CHANGELOG.md, and print its notes.

Usage: python .github/scripts/release_notes.py v0.1.0 > notes.md

The release workflow runs this before it builds anything. It fails (exit 1, the reason on
stderr) unless the tag is ``v`` + the version in pyproject.toml and CHANGELOG.md has a
non-empty ``## [<version>] - YYYY-MM-DD`` section. That section's body is printed, to
become the GitHub release's notes.
"""

from __future__ import annotations

import re
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
_HEADING = re.compile(r"^## \[(?P<version>[^\]]+)\](?: - (?P<date>\d{4}-\d{2}-\d{2}))?\s*$")


class ReleaseError(Exception):
    pass


def project_version(pyproject: str) -> str:
    return tomllib.loads(pyproject)["project"]["version"]


def section(changelog: str, version: str) -> str:
    """The body of ``version``'s section, without its heading."""
    body: list[str] | None = None
    for line in changelog.splitlines():
        match = _HEADING.match(line)
        if match:
            if body is not None:
                break
            if match["version"] == version:
                if not match["date"]:
                    raise ReleaseError(f"CHANGELOG.md: the {version} heading has no date")
                body = []
            continue
        if body is not None:
            body.append(line)
    if body is None:
        raise ReleaseError(f"CHANGELOG.md has no section for {version}")
    text = "\n".join(body).strip()
    if not text:
        raise ReleaseError(f"CHANGELOG.md: the {version} section is empty")
    return text + "\n"


def notes(tag: str, pyproject: str, changelog: str) -> str:
    version = project_version(pyproject)
    if tag != f"v{version}":
        raise ReleaseError(f"tag {tag} doesn't match pyproject.toml's version {version}")
    return section(changelog, version)


def main(argv: list[str]) -> int:
    if len(argv) != 1:
        print(__doc__, file=sys.stderr)
        return 2
    try:
        out = notes(
            argv[0],
            (ROOT / "pyproject.toml").read_text(encoding="utf-8"),
            (ROOT / "CHANGELOG.md").read_text(encoding="utf-8"),
        )
    except ReleaseError as exc:
        print(f"release check failed: {exc}", file=sys.stderr)
        return 1
    sys.stdout.write(out)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
