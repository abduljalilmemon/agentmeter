"""The browser pages: GET /runs/{id}/view, the run report (PLAN §2: "a minimal run
report page"), and GET /admin/console, the admin console.

Each page is a static shell: it holds no data. Its script asks for the admin token,
keeps it in the tab's sessionStorage (shared by both pages) and fetches the JSON API
with a bearer header, so the token never appears in a URL.

The inline script and style are allowed by their sha256 hashes in the
Content-Security-Policy; nothing else may run or load.
"""

from __future__ import annotations

import base64
import hashlib
import re
from functools import cache
from importlib.resources import files

PAGE_FILE = "run_report.html"
CONSOLE_FILE = "admin_console.html"
_BLOCK = r"<{tag}>(.*?)</{tag}>"


def _sha256(text: str) -> str:
    digest = hashlib.sha256(text.encode("utf-8")).digest()
    return "'sha256-" + base64.b64encode(digest).decode() + "'"


def _inline(html: str, tag: str, name: str) -> str:
    blocks = re.findall(_BLOCK.format(tag=tag), html, flags=re.DOTALL)
    if len(blocks) != 1:
        raise ValueError(f"{name} must have exactly one inline <{tag}> block")
    return blocks[0]


@cache
def page(name: str = PAGE_FILE) -> tuple[str, dict[str, str]]:
    """The page's HTML and its response headers (CSP with the inline blocks' hashes)."""
    html = files("app").joinpath("static", name).read_text(encoding="utf-8")
    csp = "; ".join(
        [
            "default-src 'none'",
            f"script-src {_sha256(_inline(html, 'script', name))}",
            f"style-src {_sha256(_inline(html, 'style', name))}",
            "connect-src 'self'",
            "img-src data:",
            "base-uri 'none'",
            "form-action 'none'",
            "frame-ancestors 'none'",
        ]
    )
    headers = {
        "Content-Security-Policy": csp,
        "Cache-Control": "no-store",
        "Referrer-Policy": "no-referrer",
        "X-Content-Type-Options": "nosniff",
        "X-Frame-Options": "DENY",
    }
    return html, headers
