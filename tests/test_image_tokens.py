"""Per-model image input tokens (app/image_tokens.py). Expected values are OpenAI's own
worked examples where the vision guide gives them."""

import base64
import random
import struct
from decimal import Decimal
from pathlib import Path

import pytest

from app.config import ModelPrice, PatchImageCost, TileImageCost
from app.estimate import count_input_tokens, estimate
from app.image_tokens import MAX_TILES, image_size, image_tokens, patch_tokens, tile_tokens
from app.pricing import PriceTable

GPT_4O = TileImageCost(base=85, tile=170)
GPT_4O_MINI = TileImageCost(base=2833, tile=5667)
ASTRA = PatchImageCost(multiplier=Decimal("1.2"), max_patches=2500)  # gpt-6-astra, high
GPT_41_MINI = PatchImageCost(multiplier=Decimal("1.62"), max_patches=6144)


# --- image headers --------------------------------------------------------------------


def data_url(raw: bytes, mime: str = "image/png") -> str:
    return f"data:{mime};base64,{base64.b64encode(raw).decode()}"


def png(w: int, h: int) -> bytes:
    return (
        b"\x89PNG\r\n\x1a\n"
        + struct.pack(">I", 13)
        + b"IHDR"
        + struct.pack(">II", w, h)
        + (b"\x08\x02\x00\x00\x00" + b"\x00" * 64)
    )


def gif(w: int, h: int) -> bytes:
    return b"GIF89a" + struct.pack("<HH", w, h) + b"\x00" * 32


def webp_vp8(w: int, h: int) -> bytes:
    frame = b"\x00\x00\x00" + b"\x9d\x01\x2a" + struct.pack("<HH", w, h) + b"\x00" * 16
    return (
        b"RIFF"
        + struct.pack("<I", 4 + 8 + len(frame))
        + b"WEBP"
        + b"VP8 "
        + (struct.pack("<I", len(frame)) + frame)
    )


def webp_vp8l(w: int, h: int) -> bytes:
    bits = (w - 1) | ((h - 1) << 14)
    body = b"\x2f" + bits.to_bytes(4, "little") + b"\x00" * 16
    return (
        b"RIFF"
        + struct.pack("<I", 4 + 8 + len(body))
        + b"WEBP"
        + b"VP8L"
        + (struct.pack("<I", len(body)) + body)
    )


def webp_vp8x(w: int, h: int) -> bytes:
    body = b"\x00" * 4 + (w - 1).to_bytes(3, "little") + (h - 1).to_bytes(3, "little")
    return (
        b"RIFF"
        + struct.pack("<I", 4 + 8 + len(body) + 16)
        + b"WEBP"
        + b"VP8X"
        + (struct.pack("<I", len(body)) + body + b"\x00" * 16)
    )


def jpeg(w: int, h: int, exif_bytes: int = 0) -> bytes:
    out = b"\xff\xd8"
    out += b"\xff\xe0" + struct.pack(">H", 16) + b"JFIF\x00" + b"\x00" * 9
    while exif_bytes > 0:  # metadata before the frame header, as cameras write it
        size = min(exif_bytes, 65_000)
        out += b"\xff\xe1" + struct.pack(">H", size + 2) + b"\x00" * size
        exif_bytes -= size
    out += b"\xff\xc2" + struct.pack(">HBHHB", 17, 8, h, w, 3) + b"\x00" * 9  # progressive
    return out + b"\x00" * 64 + b"\xff\xd9"


@pytest.mark.parametrize(
    ("raw", "mime"),
    [
        (png(1024, 768), "image/png"),
        (gif(1024, 768), "image/gif"),
        (webp_vp8(1024, 768), "image/webp"),
        (webp_vp8l(1024, 768), "image/webp"),
        (webp_vp8x(1024, 768), "image/webp"),
        (jpeg(1024, 768), "image/jpeg"),
        (jpeg(1024, 768, exif_bytes=150_000), "image/jpeg"),  # long EXIF/ICC first
    ],
)
def test_image_size_from_the_header(raw: bytes, mime: str) -> None:
    assert image_size(data_url(raw, mime)) == (1024, 768)


def test_image_size_ignores_line_breaks_in_the_base64() -> None:
    encoded = base64.encodebytes(png(640, 480)).decode()  # 76-char lines
    assert image_size(f"data:image/png;base64,{encoded}") == (640, 480)


@pytest.mark.parametrize(
    "url",
    [
        "https://example.com/cat.png",  # never fetched
        "data:image/png,not-base64",
        "data:image/png;base64,!!!!",
        "data:image/png;base64," + base64.b64encode(b"just some bytes").decode(),
        data_url(png(0, 10)),
        data_url(jpeg(1024, 768)[:24]),  # cut inside the frame header
        data_url(b"\x89PNG\r\n\x1a\n"),  # cut before IHDR
    ],
)
def test_unknown_sizes(url: str) -> None:
    assert image_size(url) is None


# --- the tile rule ----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("size", "detail", "tokens"),
    [
        # OpenAI's documented gpt-4o examples:
        ((1024, 1024), "high", 765),  # 768x768: 4 tiles
        ((2048, 4096), "high", 1105),  # 1024x2048, then 768x1536: 6 tiles
        ((4096, 8192), "low", 85),  # low: the base, whatever the size
        ((2048, 768), "auto", 1445),  # the most an image can cost: 8 tiles
        ((512, 512), None, 255),  # small images aren't enlarged: 1 tile
        ((300, 4000), "high", 765),  # 154x2048 (rounded up), short side under 768: 1x4
    ],
)
def test_tile_rule_gpt_4o(size: tuple[int, int], detail: str | None, tokens: int) -> None:
    assert tile_tokens(GPT_4O, size, detail) == tokens


def test_tile_rule_gpt_4o_mini() -> None:
    # 1536x1536 -> 768x768: 4 tiles at 5667 plus 2833, the figure OpenAI's calculator gives.
    assert tile_tokens(GPT_4O_MINI, (1536, 1536), "high") == 25_501
    assert tile_tokens(GPT_4O_MINI, (1536, 1536), "low") == 2833
    assert tile_tokens(GPT_4O_MINI, None, "high") == 2833 + 8 * 5667  # 48,169


def test_unknown_size_gets_the_largest_tile_count() -> None:
    assert tile_tokens(GPT_4O, None, None) == 85 + 170 * MAX_TILES
    assert tile_tokens(GPT_4O, None, "low") == 85


def test_no_size_costs_more_than_the_unknown_size_estimate() -> None:
    rng = random.Random(7)
    worst = tile_tokens(GPT_4O, None, "high")
    for _ in range(20_000):
        size = (rng.randint(1, 20_000), rng.randint(1, 20_000))
        assert tile_tokens(GPT_4O, size, "high") <= worst, size


# --- the patch rule ---------------------------------------------------------------------


@pytest.mark.parametrize(
    ("size", "tokens"),
    [
        # OpenAI's documented gpt-6-astra (high detail) examples:
        ((1024, 1024), 1229),  # 1,024 patches x 1.2 = 1228.8
        ((2048, 2048), 3000),  # over the 2,500-patch budget: 2,500 x 1.2, exactly
        ((4096, 512), 2458),  # 2,048 patches x 1.2 = 2457.6
        (None, 3000),
    ],
)
def test_patch_rule(size: tuple[int, int] | None, tokens: int) -> None:
    assert patch_tokens(ASTRA, size) == tokens


def test_patch_multiplier_is_exact() -> None:
    """2500 x 1.2 as floats is 3000.0000000000005, which would round up to 3001."""
    assert patch_tokens(ASTRA, None) == 3000
    assert patch_tokens(GPT_41_MINI, None) == 9954  # 6144 x 1.62 = 9953.28


# --- through the estimate ---------------------------------------------------------------


def parts(*image_urls) -> list[dict]:
    content = [{"type": "text", "text": "what is this?"}]
    content += [{"type": "image_url", "image_url": u} for u in image_urls]
    return [{"role": "user", "content": content}]


def test_image_tokens_reads_url_and_detail() -> None:
    small = data_url(png(512, 512))
    assert image_tokens(GPT_4O, {"url": small}) == 255
    assert image_tokens(GPT_4O, {"url": small, "detail": "low"}) == 85
    assert image_tokens(GPT_4O, {"url": "https://x/y.png"}) == 1445
    assert image_tokens(GPT_4O, small) == 255  # a bare string, as some clients send
    assert image_tokens(GPT_4O, None) == 1445


def test_the_estimate_uses_the_models_formula() -> None:
    prices = PriceTable(
        {
            "gpt-4o-mini": ModelPrice(input="0.15", output="0.60", image=GPT_4O_MINI),
            "gpt-4o": ModelPrice(input="2.5", output="10"),  # no formula: flat count
        }
    )
    body = {"messages": parts({"url": "https://x/y.png"}), "max_tokens": 0}
    text_only = count_input_tokens("gpt-4o-mini", parts(), image_part_tokens=0)
    mini = estimate(prices, "gpt-4o-mini", body, 1024, image_part_tokens=1105)
    assert mini.input_tokens == text_only + 48_169
    flat = estimate(prices, "gpt-4o", body, 1024, image_part_tokens=1105)
    assert flat.input_tokens == count_input_tokens("gpt-4o", parts(), 0) + 1105


def test_two_images_are_counted_separately() -> None:
    prices = PriceTable({"gpt-4o": ModelPrice(input="2.5", output="10", image=GPT_4O)})
    body = {
        "messages": parts({"url": data_url(png(512, 512))}, {"url": "x", "detail": "low"}),
        "max_tokens": 0,
    }
    base = count_input_tokens("gpt-4o", parts(), 0)
    assert estimate(prices, "gpt-4o", body, 1024).input_tokens == base + 255 + 85


FIXTURES = Path(__file__).parent / "fixtures"


@pytest.mark.parametrize(
    ("name", "mime"),
    [
        ("edge-123x45.png", "image/png"),
        ("edge-123x45.jpg", "image/jpeg"),
        ("edge-123x45.webp", "image/webp"),
        ("edge-123x45-lossless.webp", "image/webp"),
    ],
)
def test_image_size_of_real_encoder_output(name: str, mime: str) -> None:
    """Files written by a real encoder (Edge's canvas.toDataURL), not hand-built headers."""
    assert image_size(data_url((FIXTURES / name).read_bytes(), mime)) == (123, 45)


def test_the_proxy_reserves_the_image_formula(redis_db) -> None:
    """gpt-4o-mini bills a remote image at up to 48,169 tokens: with the formula, a $0.005
    run can't afford it; with the old flat 1,105 tokens it could, and would overspend."""
    import httpx
    from fastapi.testclient import TestClient

    from app.main import create_app
    from mock_upstream.main import app as mock_app
    from tests.conftest import TEST_PRICING, make_settings

    body = {"model": "gpt-4o-mini", "messages": parts({"url": "https://x/cat.png"})}
    headers = {"X-AM-Run-Budget": "0.005"}
    mini_with_formula = {
        **TEST_PRICING,
        "gpt-4o-mini": {**TEST_PRICING["gpt-4o-mini"], "image": {"base": 2833, "tile": 5667}},
    }
    for pricing, run, status in ((TEST_PRICING, "flat", 200), (mini_with_formula, "tile", 429)):
        settings = make_settings(pricing=pricing)
        app = create_app(settings, upstream_transport=httpx.ASGITransport(app=mock_app))
        with TestClient(app) as c:
            resp = c.post(
                "/v1/chat/completions", json=body, headers={**headers, "X-AM-Run-Id": run}
            )
        assert resp.status_code == status, resp.text
        if status == 429:  # 48,169 image tokens + text at $0.15/M, 1,024 out at $0.60/M
            assert resp.json()["error"]["estimate_usd"] > 0.0078
