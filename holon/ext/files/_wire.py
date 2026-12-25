"""Shared by the files server and client."""

from __future__ import annotations

import base64
from collections.abc import Mapping
from typing import Any

from mcp.types import ClientCapabilities, ServerCapabilities

EXTENSION = "io.modelcontextprotocol/files"


def b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def declared(
    capabilities: ClientCapabilities | ServerCapabilities | None,
) -> Mapping[str, Any] | None:
    settings = ((capabilities and capabilities.extensions) or {}).get(EXTENSION)
    return None if settings is None or "revision" in settings else settings
