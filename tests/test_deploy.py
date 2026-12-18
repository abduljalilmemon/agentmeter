"""The compose stack passes metrics_token through, and turning it on for Prometheus is
putting the token in deploy/secrets and uncommenting lines: check those lines,
uncommented, are a consistent config."""

import re
import shutil
import subprocess
from pathlib import Path, PurePosixPath

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
COMPOSE = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
PROMETHEUS = (REPO_ROOT / "deploy" / "prometheus.yml").read_text(encoding="utf-8")
SECRETS = "deploy/secrets"
TOKEN_FILE = f"{SECRETS}/metrics_token"


def uncomment(text: str, pattern: str) -> str:
    """Drop the ``# `` before lines matching ``pattern``, as an operator would."""
    return re.sub(rf"^(\s*)# ({pattern})", r"\1\2", text, flags=re.MULTILINE)


def enabled_prometheus() -> dict:
    return yaml.safe_load(uncomment(PROMETHEUS, r"authorization:|  credentials_file:"))


def prometheus_mounts() -> dict[str, str]:
    volumes = yaml.safe_load(COMPOSE)["services"]["prometheus"]["volumes"]
    return dict(v.split(":")[:2] for v in volumes)


def test_proxy_and_worker_get_the_metrics_token() -> None:
    services = yaml.safe_load(COMPOSE)["services"]
    for name in ("proxy", "worker"):
        env = services[name]["environment"]
        assert env["AGENTMETER_METRICS_TOKEN"] == "${AGENTMETER_METRICS_TOKEN:-}", name


def test_prometheus_scrapes_without_a_token_by_default() -> None:
    for job in yaml.safe_load(PROMETHEUS)["scrape_configs"]:
        assert "authorization" not in job


def test_the_secrets_folder_is_mounted_not_the_file() -> None:
    # Docker creates a missing bind-mounted file as a directory; a folder that's in
    # the repo always exists, so a missing token is a plain "no such file".
    mounts = prometheus_mounts()
    assert f"./{SECRETS}" in mounts
    assert not any(source.startswith(f"./{TOKEN_FILE}") for source in mounts)
    assert (REPO_ROOT / SECRETS / ".gitignore").is_file()


def test_uncommented_every_job_reads_the_token_in_the_mounted_folder() -> None:
    target = PurePosixPath(prometheus_mounts()[f"./{SECRETS}"]) / "metrics_token"
    jobs = enabled_prometheus()["scrape_configs"]
    assert {j["job_name"] for j in jobs} == {"agentmeter-proxy", "agentmeter-worker"}
    for job in jobs:
        assert job["authorization"] == {"credentials_file": str(target)}, job["job_name"]


def test_the_secrets_folder_keeps_its_contents_out_of_git() -> None:
    lines = (REPO_ROOT / SECRETS / ".gitignore").read_text(encoding="utf-8").splitlines()
    assert "*" in lines and "!.gitignore" in lines


@pytest.mark.skipif(shutil.which("git") is None, reason="git not installed")
def test_git_ignores_the_token_file() -> None:
    if not (REPO_ROOT / ".git").exists():
        pytest.skip("not a git checkout")
    result = subprocess.run(["git", "check-ignore", "-q", TOKEN_FILE], cwd=REPO_ROOT, check=False)
    assert result.returncode == 0  # 0: ignored


def test_the_services_restart_on_their_own() -> None:
    # Without a restart policy, a worker that exits stays down and alerts stop silently.
    services = yaml.safe_load(COMPOSE)["services"]
    for name in ("redis", "proxy", "worker", "prometheus"):
        assert services[name].get("restart") == "unless-stopped", name
