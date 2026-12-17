"""The compose stack passes metrics_token through, and turning it on for Prometheus is
uncommenting lines: check that those lines, uncommented, are a consistent config."""

import re
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
COMPOSE = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
PROMETHEUS = (REPO_ROOT / "deploy" / "prometheus.yml").read_text(encoding="utf-8")
TOKEN_FILE = "deploy/metrics_token"


def uncomment(text: str, pattern: str) -> str:
    """Drop the ``# `` before lines matching ``pattern``, as an operator would."""
    return re.sub(rf"^(\s*)# ({pattern})", r"\1\2", text, flags=re.MULTILINE)


def enabled_prometheus() -> dict:
    return yaml.safe_load(uncomment(PROMETHEUS, r"authorization:|  credentials_file:"))


def test_proxy_and_worker_get_the_metrics_token() -> None:
    services = yaml.safe_load(COMPOSE)["services"]
    for name in ("proxy", "worker"):
        env = services[name]["environment"]
        assert env["AGENTMETER_METRICS_TOKEN"] == "${AGENTMETER_METRICS_TOKEN:-}", name


def test_prometheus_scrapes_without_a_token_by_default() -> None:
    for job in yaml.safe_load(PROMETHEUS)["scrape_configs"]:
        assert "authorization" not in job


def test_uncommented_every_job_reads_the_mounted_token() -> None:
    services = yaml.safe_load(uncomment(COMPOSE, rf"- \./{TOKEN_FILE}:"))["services"]
    mounts = dict(v.split(":")[:2] for v in services["prometheus"]["volumes"])
    target = mounts[f"./{TOKEN_FILE}"]
    jobs = enabled_prometheus()["scrape_configs"]
    assert {j["job_name"] for j in jobs} == {"agentmeter-proxy", "agentmeter-worker"}
    for job in jobs:
        assert job["authorization"] == {"credentials_file": target}, job["job_name"]


def test_the_token_file_is_never_committed() -> None:
    ignored = (REPO_ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
    assert TOKEN_FILE in ignored
