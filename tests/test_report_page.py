"""GET /runs/{id}/view: the run report page (route rules, security headers, page script)."""

import base64
import hashlib
import json
import re
import shutil
import subprocess

import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from app.report_page import page
from tests.conftest import make_settings

TOKEN = "page-token"


def client(**settings: object) -> TestClient:
    return TestClient(create_app(make_settings(**settings)))


def _sha256(text: str) -> str:
    return "'sha256-" + base64.b64encode(hashlib.sha256(text.encode()).digest()).decode() + "'"


def test_view_is_404_without_an_admin_token() -> None:
    with client() as c:
        assert c.get("/runs/r1/view").status_code == 404


def test_view_rejects_an_invalid_run_id() -> None:
    with client(admin_token=TOKEN) as c:
        assert c.get("/runs/bad*id/view").status_code == 400


def test_view_serves_the_static_shell_with_security_headers() -> None:
    with client(admin_token=TOKEN) as c:
        resp = c.get("/runs/run-123/view")  # no bearer: the shell holds no run data
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/html")
    assert resp.text == page()[0]  # the same bytes for every run: nothing run-specific
    assert "run-123" not in resp.text
    assert resp.headers["cache-control"] == "no-store"
    assert resp.headers["x-frame-options"] == "DENY"
    assert resp.headers["x-content-type-options"] == "nosniff"
    assert resp.headers["referrer-policy"] == "no-referrer"


def test_csp_allows_exactly_the_inline_script_and_style() -> None:
    """The hashes must match the inline blocks, or browsers won't run the page at all,
    and nothing in the page may need anything the policy forbids."""
    html, headers = page()
    csp = dict(part.strip().split(" ", 1) for part in headers["Content-Security-Policy"].split(";"))
    (script,) = re.findall(r"<script>(.*?)</script>", html, flags=re.DOTALL)
    (style,) = re.findall(r"<style>(.*?)</style>", html, flags=re.DOTALL)
    assert csp["script-src"] == _sha256(script)
    assert csp["style-src"] == _sha256(style)
    assert csp["default-src"] == "'none'" and csp["connect-src"] == "'self'"
    assert csp["frame-ancestors"] == "'none'"
    assert html.count("<script") == 1 and html.count("<style") == 1
    assert not re.search(r"\son\w+\s*=", html), "inline event handler (blocked by the CSP)"
    assert not re.search(r"\sstyle\s*=", html), "inline style attribute (blocked by the CSP)"
    assert not re.search(r"\s(src|href)\s*=\s*\"(https?:)?//", html), "external resource"
    assert "innerHTML" not in script  # untrusted strings (agent, team, reason) go via textContent


def _helpers() -> str:
    script = re.search(r"<script>(.*?)</script>", page()[0], flags=re.DOTALL)[1]
    start = script.index("// --- pure helpers")
    end = script.index("// --- end pure helpers ---")
    return script[start:end]


CASES = {
    # Money is integer micro-USD, formatted with BigInt: exact up to 2^53 - 1.
    "formatUsd(42)": "$0.000042",
    "formatUsd(0)": "$0.00",
    "formatUsd(500000)": "$0.50",
    "formatUsd(100)": "$0.0001",
    "formatUsd(1234567891)": "$1,234.567891",
    "formatUsd(9007199254740991)": "$9,007,199,254.740991",
    "formatUsd(-14)": "-$0.000014",
    "formatUsd(1.5)": "—",
    "formatUsd(null)": "—",
    "percentBp(84, 100)": 8400,
    "percentBp(1, 3)": 3333,
    "percentBp(9007199254740991, 9007199254740991)": 10000,
    "percentBp(5, 0)": None,
    "percentBp(5, null)": None,
    "formatBp(8400)": "84.00%",
    "formatBp(1)": "0.01%",
    "formatBp(12345)": "123.45%",
    "formatBp(null)": "—",
    "formatInt(1234567)": "1,234,567",
    "relativeTime(1000, 5000)": "just now",
    "relativeTime(0, 125000)": "2 min ago",
    "relativeTime(0, 3 * 86400000)": "3 d ago",
    "runIdFromPath('/runs/demo-loop/view')": "demo-loop",
    "runIdFromPath('/runs/a%3Ab/view/')": "a:b",
    "runIdFromPath('/runs/x')": None,
    "runIdFromPath('/runs/%E0%A4%A/view')": None,
    "reasonLabel('step_cap')": "Step cap reached",
}


@pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")
def test_page_helpers_in_node() -> None:
    exprs = list(CASES)
    program = _helpers() + "\nconsole.log(JSON.stringify([" + ", ".join(exprs) + "]));\n"
    out = subprocess.run(
        ["node", "-e", program], capture_output=True, encoding="utf-8", timeout=30, check=True
    ).stdout
    results = dict(zip(exprs, json.loads(out), strict=True))
    assert results == CASES
