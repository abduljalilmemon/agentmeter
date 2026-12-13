"""Turn pytest's short summary into GitHub Actions error annotations.

Usage: python .github/scripts/pytest_annotations.py pytest.out

pytest run with ``-rfE`` ends with lines like

    FAILED tests/test_x.py::test_name[param] - AssertionError: assert 1 == 2
    ERROR tests/test_y.py::test_other - redis.exceptions.ConnectionError: ...

Each becomes ``::error file=...,title=...::message``. Annotations are public on the run
page and in the API, while the job log needs a GitHub login, so this is how a failure's
name can be read without one. GitHub shows at most 10 error annotations per step; the
rest are still in the log.
"""

from __future__ import annotations

import re
import sys

_LINE = re.compile(r"^(FAILED|ERROR) (\S+?)(?: - (.*))?$")


def _data(value: str) -> str:
    return value.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def _prop(value: str) -> str:
    return _data(value).replace(":", "%3A").replace(",", "%2C")


def annotations(lines: list[str]) -> list[str]:
    out = []
    for line in lines:
        match = _LINE.match(line.rstrip("\n"))
        if not match:
            continue
        kind, test, reason = match.groups()
        path = test.split("::", 1)[0]
        props = f"file={_prop(path)},title={_prop(f'{kind} {test}')}"
        out.append(
            f"::error {props}::{_data(f'{kind} {test}' + (f' - {reason}' if reason else ''))}"
        )
    return out


def main(argv: list[str]) -> int:
    with open(argv[1], encoding="utf-8", errors="replace") as f:
        for annotation in annotations(f.readlines()):
            print(annotation)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
