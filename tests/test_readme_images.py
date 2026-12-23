"""Every image the README shows is a file in the repository."""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
README = (ROOT / "README.md").read_text(encoding="utf-8")
LOCAL = re.compile(r'(?:src|srcset)="(?!https?://)([^"]+)"|!\[[^\]]*\]\((?!https?://)([^)\s]+)\)')


def test_every_local_image_in_the_readme_exists() -> None:
    paths = [a or b for a, b in LOCAL.findall(README)]
    assert paths, "the README shows no local images"
    missing = [p for p in paths if not (ROOT / p).is_file()]
    assert missing == []


def test_the_logo_has_a_dark_and_a_light_version() -> None:
    assert 'srcset="docs/logo-for-dark-background.png"' in README
    assert 'src="docs/logo-for-light-background.png"' in README
    assert README.index("logo-for-dark-background") < README.index("AgentMeter stops")
