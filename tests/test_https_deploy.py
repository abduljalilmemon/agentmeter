"""deploy/compose.https.yml and deploy/Caddyfile: HTTPS in front, nothing else published."""

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent
BASE = ROOT / "docker-compose.yml"
HTTPS = ROOT / "deploy" / "compose.https.yml"
CADDYFILE = (ROOT / "deploy" / "Caddyfile").read_text(encoding="utf-8")
GUIDE = (ROOT / "docs" / "deploy.md").read_text(encoding="utf-8")


class _Tagged:
    def __init__(self, tag: str, value: object) -> None:
        self.tag, self.value = tag, value


class _ComposeLoader(yaml.SafeLoader):
    """Reads Compose's merge tags (!reset, !override) instead of failing on them."""


def _tagged(loader: yaml.SafeLoader, node: yaml.Node) -> _Tagged:
    if isinstance(node, yaml.SequenceNode):
        return _Tagged(node.tag, loader.construct_sequence(node))
    if isinstance(node, yaml.MappingNode):
        return _Tagged(node.tag, loader.construct_mapping(node))
    return _Tagged(node.tag, loader.construct_scalar(node))


for _tag in ("!reset", "!override"):
    _ComposeLoader.add_constructor(_tag, _tagged)


def _load(path: Path) -> dict:
    return yaml.load(path.read_text(encoding="utf-8"), Loader=_ComposeLoader)


BASE_SERVICES = _load(BASE)["services"]
HTTPS_SERVICES = _load(HTTPS)["services"]


def _published_ports(services: dict) -> dict[str, list[str]]:
    return {name: svc["ports"] for name, svc in services.items() if svc.get("ports")}


def test_every_port_the_base_file_publishes_is_taken_away() -> None:
    published = _published_ports(BASE_SERVICES)
    assert set(published) >= {"redis", "proxy"}
    for name in published:
        ports = HTTPS_SERVICES[name]["ports"]
        assert isinstance(ports, _Tagged) and ports.tag == "!reset" and ports.value == [], name


def test_only_caddy_is_published_on_80_and_443() -> None:
    caddy = HTTPS_SERVICES["caddy"]
    assert caddy["ports"] == ["80:80", "443:443", "443:443/udp"]
    assert re.fullmatch(r"caddy:\d+\.\d+\.\d+-alpine", caddy["image"])  # pinned
    assert caddy["restart"] == "unless-stopped"
    assert caddy["environment"]["AGENTMETER_DOMAIN"] == "${AGENTMETER_DOMAIN:-localhost}"


def test_caddy_reads_this_caddyfile_and_keeps_its_certificates() -> None:
    volumes = HTTPS_SERVICES["caddy"]["volumes"]
    assert "./deploy/Caddyfile:/etc/caddy/Caddyfile:ro" in volumes
    assert "caddy-data:/data" in volumes
    assert "caddy-data" in _load(HTTPS)["volumes"]


def test_the_caddyfile_serves_the_domain_and_hides_metrics() -> None:
    assert re.search(r"^\{\$AGENTMETER_DOMAIN\} \{$", CADDYFILE, flags=re.MULTILINE)
    assert re.search(r"^\s*@metrics path /metrics$", CADDYFILE, flags=re.MULTILINE)
    assert re.search(r"^\s*respond @metrics 404$", CADDYFILE, flags=re.MULTILINE)
    assert re.search(r"^\s*flush_interval -1$", CADDYFILE, flags=re.MULTILINE)


def test_caddy_forwards_to_the_port_the_proxy_listens_on() -> None:
    target = re.search(r"^\s*reverse_proxy (\S+):(\d+) \{$", CADDYFILE, flags=re.MULTILINE)
    assert target, "no reverse_proxy line"
    service, port = target.groups()
    assert service in BASE_SERVICES
    assert BASE_SERVICES[service]["healthcheck"]["test"][-1] == "proxy"
    assert f'"--port", "{port}"' in (ROOT / "Dockerfile").read_text(encoding="utf-8")


def test_the_upstream_can_be_chosen_without_editing_compose() -> None:
    env = BASE_SERVICES["proxy"]["environment"]
    assert env["AGENTMETER_UPSTREAM"] == "${AGENTMETER_UPSTREAM:-http://mock_upstream:8000/v1}"


def test_the_guide_checks_every_published_port() -> None:
    checklist = GUIDE[GUIDE.index("## Before you go live") :]
    for ports in _published_ports(BASE_SERVICES).values():
        for spec in ports:
            host_port = spec.split(":")[0]
            assert host_port in checklist, host_port
    assert "docs/deploy.md" in (ROOT / "README.md").read_text(encoding="utf-8")
    assert "compose.https.yml" in BASE.read_text(encoding="utf-8")


@pytest.mark.skipif(shutil.which("docker") is None, reason="docker not installed")
def test_compose_merges_them_with_only_caddy_published() -> None:
    done = subprocess.run(
        ["docker", "compose", "-f", str(BASE), "-f", str(HTTPS), "config", "--format", "json"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    services = json.loads(done.stdout)["services"]
    published = {name: svc["ports"] for name, svc in services.items() if svc.get("ports")}
    assert set(published) == {"caddy"}
    assert {(p["published"], p.get("protocol", "tcp")) for p in published["caddy"]} == {
        ("80", "tcp"),
        ("443", "tcp"),
        ("443", "udp"),
    }
