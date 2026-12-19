"""The worker's health gauges: when its loop last got through to Redis, and the alert
backlog (pending and lag), plus the example Prometheus rules that use them."""

import math
import re
from pathlib import Path

import pytest
import redis
import yaml
from prometheus_client import generate_latest

from app.events import STREAM_KEY
from app.metrics import WorkerMetrics
from tests.test_worker import SETTLED, THRESHOLD, Hook
from tests.test_worker_recovery import fast_blocks, running, stop, until
from tests.test_worker_recovery import make_worker as make_worker  # the fixture
from worker.alerts import AlertWorker

pytestmark = pytest.mark.usefixtures("redis_db")

REPO_ROOT = Path(__file__).resolve().parent.parent
DEPLOY = REPO_ROOT / "deploy"


def gauges(worker: AlertWorker) -> tuple[float, float, float]:
    m = worker.metrics
    return m.pending._value.get(), m.lag._value.get(), m.last_loop._value.get()


async def test_backlog_before_and_after_a_failing_pass(redis_db: redis.Redis, make_worker) -> None:
    for fields in (THRESHOLD, SETTLED, THRESHOLD):
        redis_db.xadd(STREAM_KEY, fields)
    worker = make_worker(Hook([500, 500]))
    worker.clock = lambda: 1_765_000_000.0
    await worker.ensure_group()

    await worker.observe()
    assert gauges(worker) == (0, 3, 1_765_000_000.0)  # nothing read yet

    await worker.run_once(block_ms=None)
    await worker.observe()
    pending, lag, _ = gauges(worker)
    assert (pending, lag) == (2, 0)  # the two alerts failed; the settle was acked


async def test_pending_clears_once_delivered(redis_db: redis.Redis, make_worker) -> None:
    redis_db.xadd(STREAM_KEY, THRESHOLD)
    worker = make_worker(Hook())
    await worker.ensure_group()
    await worker.run_once(block_ms=None)
    await worker.observe()
    assert gauges(worker)[:2] == (0, 0)


async def test_lag_is_nan_when_redis_cant_tell(redis_db: redis.Redis, make_worker) -> None:
    ids = [redis_db.xadd(STREAM_KEY, SETTLED) for _ in range(3)]
    redis_db.xdel(STREAM_KEY, ids[1])  # a deleted entry the group hasn't read
    worker = make_worker(Hook())
    await worker.ensure_group()
    worker.metrics.lag.set(7)
    await worker.observe()
    assert math.isnan(gauges(worker)[1])


async def test_only_its_own_group_counts(redis_db: redis.Redis, make_worker) -> None:
    redis_db.xadd(STREAM_KEY, SETTLED)
    for other in ("a-first", "z-last"):  # Redis lists groups by name: on both sides
        redis_db.xgroup_create(STREAM_KEY, other, id="$")
    worker = make_worker(Hook())
    await worker.ensure_group()
    await worker.observe()
    assert gauges(worker)[1] == 1  # not the other groups' 0


async def test_the_loop_sets_the_clock_after_each_pass(
    redis_db: redis.Redis, make_worker, monkeypatch: pytest.MonkeyPatch
) -> None:
    worker = make_worker(Hook())
    await fast_blocks(worker, monkeypatch)
    ticks = iter(range(1, 10_000))
    worker.clock = lambda: float(next(ticks))
    task = await running(worker)
    try:
        await until(lambda: worker.metrics.last_loop._value.get() >= 3)
    finally:
        await stop(task)


async def test_a_failing_loop_stops_the_clock(
    redis_db: redis.Redis, make_worker, monkeypatch: pytest.MonkeyPatch
) -> None:
    worker = make_worker(Hook())
    await fast_blocks(worker, monkeypatch)
    worker.clock = lambda: 42.0
    calls = 0

    async def failing(block_ms=None) -> int:
        nonlocal calls
        calls += 1
        raise redis.ConnectionError("down")

    monkeypatch.setattr(worker, "run_once", failing)
    task = await running(worker)
    try:
        await until(lambda: calls >= 3)
    finally:
        await stop(task)
    assert gauges(worker)[2] == 0  # never set: Prometheus sees it as stale


def test_the_gauges_are_exported() -> None:
    text = generate_latest(WorkerMetrics().registry).decode()
    for name in ("am_worker_last_loop_timestamp_seconds", "am_alerts_pending", "am_alerts_lag"):
        assert f"# TYPE {name} gauge" in text, name


# --- the example Prometheus rules


def test_prometheus_loads_the_rules_compose_mounts() -> None:
    prometheus = yaml.safe_load((DEPLOY / "prometheus.yml").read_text(encoding="utf-8"))
    compose = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    mounts = dict(v.split(":")[:2] for v in compose["services"]["prometheus"]["volumes"])
    assert prometheus["rule_files"] == ["alert_rules.yml"]  # relative to prometheus.yml
    assert mounts["./deploy/alert_rules.yml"] == "/etc/prometheus/alert_rules.yml"
    assert mounts["./deploy/prometheus.yml"] == "/etc/prometheus/prometheus.yml"


def test_the_rules_use_only_metrics_that_exist() -> None:
    rules = yaml.safe_load((DEPLOY / "alert_rules.yml").read_text(encoding="utf-8"))
    exported = generate_latest(WorkerMetrics().registry).decode()
    exprs = [r["expr"] for g in rules["groups"] for r in g["rules"]]
    used = {m for e in exprs for m in re.findall(r"\bam_\w+", e)}
    assert used == {
        "am_worker_last_loop_timestamp_seconds",
        "am_alerts_pending",
        "am_alerts_lag",
    }
    for name in used:
        assert f"# TYPE {name} " in exported, name
    jobs = set(re.findall(r'job="([^"]+)"', " ".join(exprs)))
    prometheus = yaml.safe_load((DEPLOY / "prometheus.yml").read_text(encoding="utf-8"))
    assert jobs <= {c["job_name"] for c in prometheus["scrape_configs"]}
