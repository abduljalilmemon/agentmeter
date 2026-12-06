"""Input tokens for one image part, per model (OpenAI's vision rules), never under-counted.

Rules from OpenAI's vision guide (https://developers.openai.com/api/docs/guides/images-vision,
checked 2026-12-06):

Tile rule (``TileImageCost``: gpt-4o, gpt-4o-mini, gpt-4.1, gpt-5, gpt-5.1, o1, o3):
  detail "low": the model's base tokens, whatever the size. Otherwise ("high", "auto"):
  1. scale down to fit in 2048 x 2048, keeping the aspect ratio (never enlarged);
  2. if the shortest side exceeds 768 px, scale it down to 768 and round the other down;
  3. tokens = base + tile x (512 px squares needed to cover the image).
  After step 2 the short side is at most 768 (2 tiles) and the long one at most 2048
  (4 tiles), so no image costs more than base + 8 x tile: that is the estimate when the
  size isn't known.

Patch rule (``PatchImageCost``: gpt-4.1-mini, o4-mini, gpt-5-mini, gpt-5.2 and later):
  tokens = ceil(patches x multiplier), patches = ceil(w / 32) x ceil(h / 32) after the
  model scales the image down to its pixel and patch limits (which depend on the model and
  the detail level). Scaling down never adds patches, so ceil(w / 32) x ceil(h / 32) of
  the original size, capped at ``max_patches``, is an upper bound for every detail level;
  ``max_patches`` alone is the estimate when the size isn't known.

The size is known only for base64 ``data:`` URLs: it's read from the PNG, GIF, WebP or JPEG
header, without decoding the image. Remote URLs are never fetched, so they get the worst
case. A wrong guess only makes the reservation larger; settlement uses the real usage.
"""

from __future__ import annotations

import base64
import binascii
import math
import struct
from typing import Any

from app.config import PatchImageCost, TileImageCost

FIT_SQUARE = 2048
SHORT_SIDE = 768
TILE_PX = 512
MAX_TILES = 8  # 2 x 4, see above
PATCH_PX = 32

# Enough of the file for the dimensions: PNG, GIF and WebP have them in the first 30
# bytes, a JPEG after its metadata segments (EXIF and ICC profiles can be long).
_HEADER_BYTES = 256 * 1024
_HEADER_CHARS = _HEADER_BYTES // 3 * 4
_JPEG_SOF = frozenset(
    {0xC0, 0xC1, 0xC2, 0xC3, 0xC5, 0xC6, 0xC7, 0xC9, 0xCA, 0xCB, 0xCD, 0xCE, 0xCF}
)


def image_tokens(cost: TileImageCost | PatchImageCost, image_url: Any) -> int:
    """Upper bound of the input tokens for one ``image_url`` content part's value."""
    url, detail = _url_and_detail(image_url)
    size = image_size(url) if url else None
    if isinstance(cost, TileImageCost):
        return tile_tokens(cost, size, detail)
    return patch_tokens(cost, size)


def tile_tokens(cost: TileImageCost, size: tuple[int, int] | None, detail: str | None) -> int:
    if detail == "low":
        return cost.base
    if size is None:
        return cost.base + cost.tile * MAX_TILES
    width, height = size
    longest = max(width, height)
    if longest > FIT_SQUARE:  # step 1; rounding up can only add tiles
        width = math.ceil(width * FIT_SQUARE / longest)
        height = math.ceil(height * FIT_SQUARE / longest)
    shortest = min(width, height)
    if shortest > SHORT_SIDE:  # step 2: short side to 768, the other rounded down
        if width <= height:
            width, height = SHORT_SIDE, height * SHORT_SIDE // width
        else:
            width, height = width * SHORT_SIDE // height, SHORT_SIDE
    tiles = math.ceil(width / TILE_PX) * math.ceil(height / TILE_PX)
    return cost.base + cost.tile * min(tiles, MAX_TILES)


def patch_tokens(cost: PatchImageCost, size: tuple[int, int] | None) -> int:
    patches = cost.max_patches
    if size is not None:
        width, height = size
        patches = min(patches, math.ceil(width / PATCH_PX) * math.ceil(height / PATCH_PX))
    return math.ceil(patches * cost.multiplier)  # Decimal: exact, no float rounding


def _url_and_detail(image_url: Any) -> tuple[str | None, str | None]:
    if isinstance(image_url, str):
        return image_url, None
    if isinstance(image_url, dict):
        url, detail = image_url.get("url"), image_url.get("detail")
        return (url if isinstance(url, str) else None), (
            detail if isinstance(detail, str) else None
        )
    return None, None


def image_size(url: str) -> tuple[int, int] | None:
    """(width, height) of a base64 ``data:`` URL image, from its header; else None."""
    if not url.startswith("data:"):
        return None
    meta, sep, payload = url.partition(",")
    if not sep or not meta.endswith(";base64"):
        return None
    chunk = "".join(payload[: _HEADER_CHARS + 64].split())[:_HEADER_CHARS]
    try:
        head = base64.b64decode(chunk[: len(chunk) // 4 * 4])
    except (binascii.Error, ValueError):
        return None
    size = _png(head) or _gif(head) or _webp(head) or _jpeg(head)
    if size is None or size[0] <= 0 or size[1] <= 0:
        return None
    return size


def _png(b: bytes) -> tuple[int, int] | None:
    if b[:8] == b"\x89PNG\r\n\x1a\n" and b[12:16] == b"IHDR" and len(b) >= 24:
        return struct.unpack(">II", b[16:24])
    return None


def _gif(b: bytes) -> tuple[int, int] | None:
    if b[:6] in (b"GIF87a", b"GIF89a") and len(b) >= 10:
        return struct.unpack("<HH", b[6:10])
    return None


def _webp(b: bytes) -> tuple[int, int] | None:
    if b[:4] != b"RIFF" or b[8:12] != b"WEBP" or len(b) < 30:
        return None
    chunk = b[12:16]
    if chunk == b"VP8 " and b[23:26] == b"\x9d\x01\x2a":  # lossy: 14-bit sizes
        width, height = struct.unpack("<HH", b[26:30])
        return width & 0x3FFF, height & 0x3FFF
    if chunk == b"VP8L" and b[20] == 0x2F:  # lossless: 14 bits each, minus one
        bits = int.from_bytes(b[21:25], "little")
        return (bits & 0x3FFF) + 1, ((bits >> 14) & 0x3FFF) + 1
    if chunk == b"VP8X":  # extended: 24-bit canvas sizes, minus one
        return int.from_bytes(b[24:27], "little") + 1, int.from_bytes(b[27:30], "little") + 1
    return None


def _jpeg(b: bytes) -> tuple[int, int] | None:
    if b[:2] != b"\xff\xd8":
        return None
    i = 2
    while i + 9 <= len(b):
        if b[i] != 0xFF:
            return None
        marker = b[i + 1]
        if marker == 0xFF:  # fill byte
            i += 1
            continue
        if marker == 0x01 or 0xD0 <= marker <= 0xD9:  # standalone markers
            i += 2
            continue
        if marker in _JPEG_SOF:
            height, width = struct.unpack(">HH", b[i + 5 : i + 9])
            return width, height
        i += 2 + struct.unpack(">H", b[i + 2 : i + 4])[0]
    return None
