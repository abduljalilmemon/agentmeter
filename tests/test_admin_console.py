"""GET /admin/console (the admin console page) and the two endpoints it reads:
GET /admin/whoami and GET /admin/agents."""

import base64
import hashlib
import json
import re
import shutil
import subprocess
from datetime import UTC, datetime, timedelta

import pytest
import redis
from fastapi.testclient import TestClient

from app.breaker import agent_breaker_key
from app.main import create_app
from app.report_page import CONSOLE_FILE, page
from tests.conftest import make_settings

pytestmark = pytest.mark.usefixtures("redis_db")

LATER = datetime.now(UTC) + timedelta(days=30)
OPERATORS = {
    "alice": "tok-alice",
    "rita": {
        "token": "tok-rita-2",
        "previous": "tok-rita-1",
        "scope": "read",
        "expires": LATER.isoformat(),
    },
}
AGENTS = {
    "budgets": {"agents": {"support-bot": {"daily_usd": 5}, "triage": {"daily_usd": 1}}},
    "loop": {
        "agent_breaker": {"runs": 3},
        "agents": {"poller": {"agent_breaker_runs": 0}, "triage": {"agent_breaker_runs": 5}},
    },
}


def client(**settings: object) -> TestClient:
    settings.setdefault("admin_tokens", OPERATORS)
    return TestClient(create_app(make_settings(**settings)))


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _sha256(text: str) -> str:
    return "'sha256-" + base64.b64encode(hashlib.sha256(text.encode()).digest()).decode() + "'"


# --- the page ---


def test_console_is_404_without_admin_tokens() -> None:
    with client(admin_tokens={}) as c:
        assert c.get("/admin/console").status_code == 404
        assert c.get("/admin/whoami").status_code == 404
        assert c.get("/admin/agents").status_code == 404


def test_console_serves_the_static_shell_with_security_headers() -> None:
    with client() as c:
        resp = c.get("/admin/console")  # no bearer: the shell holds no data
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/html")
    assert resp.text == page(CONSOLE_FILE)[0]
    assert resp.headers["cache-control"] == "no-store"
    assert resp.headers["x-frame-options"] == "DENY"
    assert resp.headers["referrer-policy"] == "no-referrer"


def test_console_csp_allows_exactly_its_inline_script_and_style() -> None:
    html, headers = page(CONSOLE_FILE)
    policy = headers["Content-Security-Policy"]
    csp = dict(part.strip().split(" ", 1) for part in policy.split(";"))
    (script,) = re.findall(r"<script>(.*?)</script>", html, flags=re.DOTALL)
    (style,) = re.findall(r"<style>(.*?)</style>", html, flags=re.DOTALL)
    assert csp["script-src"] == _sha256(script)
    assert csp["style-src"] == _sha256(style)
    assert csp["default-src"] == "'none'" and csp["connect-src"] == "'self'"
    assert not re.search(r"\son\w+\s*=", html), "inline event handler (blocked by the CSP)"
    assert not re.search(r"\sstyle\s*=", html), "inline style attribute (blocked by the CSP)"
    assert not re.search(r"\s(src|href)\s*=\s*\"(https?:)?//", html), "external resource"
    assert "innerHTML" not in script  # agent names and audit fields go via textContent


def test_both_pages_share_the_token_and_link_to_each_other() -> None:
    console, report = page(CONSOLE_FILE)[0], page()[0]
    key = 'TOKEN_KEY = "agentmeter.adminToken"'
    assert key in console and key in report
    assert 'href="/admin/console"' in report
    assert '"/runs/" + encodeURIComponent(' in console


# --- GET /admin/whoami ---


def test_whoami() -> None:
    with client(admin_token="legacy") as c:
        legacy = c.get("/admin/whoami", headers=bearer("legacy")).json()
        rita = c.get("/admin/whoami", headers=bearer("tok-rita-1")).json()
        assert c.get("/admin/whoami").status_code == 401
    assert legacy == {"operator": "admin", "token": "current", "scope": "admin", "expires": None}
    assert rita == {
        "operator": "rita",
        "token": "previous",
        "scope": "read",
        "expires": None,  # previous_expires is unset: only the current token expires
    }
    with client() as c:
        current = c.get("/admin/whoami", headers=bearer("tok-rita-2")).json()
    assert datetime.fromisoformat(current["expires"]) == LATER


# --- GET /admin/agents ---


def test_agents_lists_the_configured_agents_with_their_breaker(redis_db: redis.Redis) -> None:
    redis_db.hset(agent_breaker_key("triage"), mapping={"reason": "agent", "runs": "5"})
    redis_db.pexpire(agent_breaker_key("triage"), 60_000)
    with client(**AGENTS) as c:
        resp = c.get("/admin/agents", headers=bearer("tok-rita-2"))  # read-only may list
    assert resp.status_code == 200
    agents = {a["agent"]: a for a in resp.json()["agents"]}
    assert list(agents) == ["poller", "support-bot", "triage"]  # budgets and loop, sorted
    assert agents["support-bot"] == {
        "agent": "support-bot",
        "state": "closed",
        "breaker": None,
        "runs_to_open": 3,
    }
    assert agents["poller"]["runs_to_open"] == 0  # off for this agent
    triage = agents["triage"]
    assert triage["state"] == "open" and triage["runs_to_open"] == 5
    assert triage["breaker"]["runs"] == 5
    assert 0 < triage["breaker"]["closes_in_ms"] <= 60_000


def test_agents_without_config_is_an_empty_list() -> None:
    with client() as c:
        resp = c.get("/admin/agents", headers=bearer("tok-alice"))
        assert c.get("/admin/agents").status_code == 401
    assert resp.json() == {"agents": []}


def test_agents_when_redis_is_down(monkeypatch: pytest.MonkeyPatch) -> None:
    async def down(*_: object) -> None:
        raise redis.ConnectionError("down")

    with client(**AGENTS) as c:
        monkeypatch.setattr(c.app.state.breaker, "agent_breaker", down)
        assert c.get("/admin/agents", headers=bearer("tok-alice")).status_code == 503


# --- the page's script ---


def _helpers() -> str:
    script = re.search(r"<script>(.*?)</script>", page(CONSOLE_FILE)[0], flags=re.DOTALL)[1]
    start = script.index("// --- pure helpers")
    end = script.index("// --- end pure helpers ---")
    return script[start:end]


NOW = 1_765_700_000_000
CASES = {
    "isValidId('ticket-4711')": True,
    "isValidId('a:b.c_d')": True,
    "isValidId('bad id')": False,
    "isValidId('')": False,
    "isValidId('x'.repeat(129))": False,
    "streamIdMs('1765700000000-0')": 1765700000000,
    "streamIdMs('1765700000000-12')": 1765700000000,
    "streamIdMs('nope')": None,
    "streamIdMs(undefined)": None,
    "duration(999)": "1 s",
    "duration(90000)": "2 min",
    "duration(3 * 3600000 + 600000)": "3 h 10 min",
    "duration(9 * 86400000)": "9 d",
    "duration(-1)": "—",
    "expiryNote(null, 0)": None,
    f"expiryNote(new Date({NOW} + 30 * 86400000).toISOString(), {NOW})": None,
    f"expiryNote(new Date({NOW} + 2 * 86400000).toISOString(), {NOW})": (
        "Your token expires in 2 d. Ask for a new one before then."
    ),
    f"expiryNote(new Date({NOW} - 1000).toISOString(), {NOW})": "Your token has expired.",
    "expiryNote('garbage', 0)": None,
    "actionLabel({type: 'admin_action', action: 'run_reset'})": "Run reset",
    "actionLabel({type: 'admin_denied', action: 'agent_reset'})": "Agent reset refused",
    "actionLabel({type: 'admin_action', action: 'alerts_replayed'})": "Alerts replayed",
    "auditTarget({run: 'r1'})": "run r1",
    "auditTarget({agent: 'bot'})": "agent bot",
    "auditTarget({action: 'alerts_replayed'})": "dead letters",
    "auditDetail({action: 'run_reset', breaker_was: 'loop', steps_was: '4'})": (
        "breaker was open (loop), 4 steps"
    ),
    "auditDetail({action: 'run_reset', breaker_was: '', steps_was: '0'})": (
        "breaker was closed, 0 steps"
    ),
    "auditDetail({action: 'agent_reset', breaker_was: 'agent', runs_was: '3'})": (
        "breaker was open (agent), 3 stopped runs"
    ),
    "auditDetail({action: 'alerts_replayed', replayed: '1-0,2-0', failed: '', remaining: '5'})": (
        "2 replayed, 0 failed, 5 left"
    ),
    "auditDetail({type: 'admin_denied', action: 'run_reset'})": (
        "read-only token: nothing changed"
    ),
    "auditWho({operator: 'bob', token: 'previous'})": "bob (old token)",
    "auditWho({operator: 'alice', token: 'current'})": "alice",
    "auditWho({})": "unknown",
    # Money is integer micro-USD, formatted with BigInt (same rules as the run report).
    "formatUsd(28)": "$0.000028",
    "formatUsd(5000000)": "$5.00",
    "formatUsd(1234567891)": "$1,234.567891",
    "formatUsd(1.5)": "—",
    "percentBp(450000, 500000)": 9000,
    "percentBp(1, 0)": None,
    "formatBp(9000)": "90.00%",
    "barLevel(449999, 500000)": "",
    "barLevel(450000, 500000)": "warn",
    "barLevel(500000, 500000)": "danger",
    "barLevel(5, null)": "",
    "runBreaker({state: 'closed', reason: null})": ["closed", "closed"],
    "runBreaker({state: 'open', reason: 'step_cap'})": ["open", "open: step cap"],
    "runBreaker({state: 'open', reason: 'loop'})": ["open", "open: loop"],
    "runBreaker({state: 'half_open', reason: 'loop'})": ["half", "half-open"],
    "runBreaker(null)": ["closed", "closed"],
    "refreshCount(0, 50, 1000)": 50,
    "auditSummary(50, 1200, false, true)": {
        "count": "50 of 1,200",
        "empty": "No admin actions yet.",
    },
    "auditSummary(0, 0, false, false)": {"count": "", "empty": "No admin actions yet."},
    "auditSummary(3, 1200, true, false)": {
        "count": "3 matching",
        "empty": "No matching admin actions.",
    },
    "auditSummary(0, 1200, true, true)": {
        "count": "0 matching",
        "empty": "None found in the latest entries. Load older to look further back.",
    },
    "refreshCount(150, 50, 1000)": 150,
    "refreshCount(1200, 50, 1000)": 1000,
    "runBreaker({state: 'closed', reason: null, agent_open: true})": ["open", "agent stopped"],
    "runBreaker({state: 'open', reason: 'loop', agent_open: true})": [
        "open",
        "open: loop, agent stopped",
    ],
    "runBreaker({state: 'half_open', reason: 'loop', agent_open: true})": [
        "open",
        "half-open, agent stopped",
    ],
    "runBreaker({state: 'open', reason: 'loop', agent_open: false})": ["open", "open: loop"],
    "alertKind('threshold_crossed')": "Budget threshold",
    "alertKind('threshold_committed')": "Committed threshold",
    "alertKind('breaker_open')": "Breaker open",
    "alertKind('something_new')": "something_new",
    "alertKind(undefined)": "—",
    "alertPlain(':warning: AgentMeter: run budget `r1` crossed 50%')": (
        "run budget `r1` crossed 50%"
    ),
    "alertPlain(':no_entry: AgentMeter: agent `bot` stopped')": "agent `bot` stopped",
    "alertPlain('plain text')": "plain text",
    "alertPlain('x :warning: AgentMeter: y')": "x :warning: AgentMeter: y",
    "alertPlain(undefined)": "",
    "budgetGroups({day: 'D', month: 'M', global: null, agents: [], teams: []})": [],
    "budgetGroups({day: 'D', month: 'M', global: {global: 'all calls'}, agents: [], teams: []})": [
        ["Everything", "today, D UTC", [{"global": "all calls"}], "global"]
    ],
    "budgetGroups({day: 'D', month: 'M', global: null, agents: [{agent: 'a'}], "
    "teams: [{team: 't'}]})": [
        ["Agents", "today, D UTC", [{"agent": "a"}], "agent"],
        ["Teams", "this month, M UTC", [{"team": "t"}], "team"],
    ],
    "budgetGroups({day: 'D', month: 'M', global: {global: 'g'}, agents: [{agent: 'a'}], "
    "teams: []}).map((g) => g[0])": ["Everything", "Agents"],
}


@pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")
def test_console_helpers_in_node() -> None:
    exprs = list(CASES)
    program = _helpers() + "\nconsole.log(JSON.stringify([" + ", ".join(exprs) + "]));\n"
    out = subprocess.run(
        ["node", "-e", program], capture_output=True, encoding="utf-8", timeout=30, check=True
    ).stdout
    results = dict(zip(exprs, json.loads(out), strict=True))
    assert results == CASES


@pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")
def test_console_script_parses() -> None:
    """The whole script, not just the helpers, is valid JavaScript (a syntax error would
    leave the page blank)."""
    script = re.search(r"<script>(.*?)</script>", page(CONSOLE_FILE)[0], flags=re.DOTALL)[1]
    subprocess.run(
        ["node", "-e", f"new Function({json.dumps(script)})"],
        capture_output=True,
        encoding="utf-8",
        timeout=30,
        check=True,
    )
