"""A page's link preview tags, from the og.png and og.mp4 at the root of its directory."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

from bs4 import BeautifulSoup

_PROLOG = re.compile(
    r"\A\uFEFF?(?:\s+|<!--[\s\S]*?-->|<[!?][^>]*>|<(?:html|head)(?:\s+[^\s/>=]+(?:\s*=\s*(?:\"[^\"]*\"|'[^']*'|[^\s\"'>]+))?)*\s*/?>)*",
    re.IGNORECASE,
)
"""Whitespace, comments, declarations such as the doctype, and the html and head start tags: where a head's content begins, the `head`_ start
tag being optional.

.. _head: https://html.spec.whatwg.org/multipage/semantics.html#the-head-element
"""
_WHITESPACE = re.compile(r"[ \t\n\r\f]+")
_ESCAPED = re.compile(r'[&"<]')
_MEDIA = {
    "og:image",
    "og:image:url",
    "og:video",
    "og:video:url",
    "twitter:image",
    "twitter:player",
}


@dataclass(frozen=True)
class Media:
    """The media at the root of a page's directory that link previews show."""

    width: int
    height: int
    video: bool


def media(png: Path, video: bool) -> Media:
    """og.png's size, from its `IHDR`_ chunk, and whether og.mp4 is beside it.

    .. _IHDR: https://www.w3.org/TR/png-3/#11IHDR
    """
    with png.open("rb") as file:
        header = file.read(24).ljust(24, b"\0")
    return Media(int.from_bytes(header[16:20]), int.from_bytes(header[20:24]), video)


def with_preview(html: str, origin: str, path: str, media: Media) -> str:
    """A page with the `Open Graph`_ and `X card`_ tags it lacks for its og.png and og.mp4, first in its head.

    A tag the page has keeps its `structured properties`_ too, and a page that names its own image or video gets no media
    tags. X reads the image from og:image.

    .. _Open Graph: https://ogp.me/
    .. _X card: https://developer.x.com/en/docs/x-for-websites/cards/overview/markup
    .. _structured properties: https://ogp.me/#structured
    """
    page = BeautifulSoup(html, "html5lib")
    has = {
        str(meta.get("property", meta.get("name", ""))).lower()
        for meta in page.find_all("meta")
    }
    own = not has.isdisjoint(_MEDIA)
    player = media.video and not own
    title = page.find("title")
    title_text = _WHITESPACE.sub(" ", title.get_text() if title else "").strip(" ")
    description = page.select_one('meta[name="description"]')
    description_text = str(description.get("content", "")) if description else ""
    width, height = str(media.width), str(media.height)
    video = f"{origin}/og.mp4"
    groups = [
        [("og:type", "website")],
        [("og:title", title_text)],
        [("og:description", description_text)],
        [("og:url", origin + path)],
        []
        if own
        else [
            ("og:image", f"{origin}/og.png"),
            ("og:image:width", width),
            ("og:image:height", height),
        ],
        [("og:video", video), ("og:video:type", "video/mp4")] if player else [],
        [("twitter:card", "player" if player else "summary_large_image")],
        [
            ("twitter:player", f"{origin}/og-player.html"),
            ("twitter:player:width", width),
            ("twitter:player:height", height),
            ("twitter:player:stream", video),
            ("twitter:player:stream:content_type", "video/mp4"),
        ]
        if player
        else [],
    ]
    tags = "".join(
        f'<meta {"property" if name.startswith("og:") else "name"}="{name}" content="{_escape(content)}">'
        for group in groups
        if group and group[0][1] and group[0][0] not in has
        for name, content in group
    )
    return _PROLOG.sub(lambda prolog: prolog[0] + tags, html, count=1)


def _escape(value: str) -> str:
    return _ESCAPED.sub(lambda character: f"&#{ord(character[0])};", value)


PLAYER = '<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><meta name="robots" content="noindex"><title>Player</title><style>html,body{height:100%;margin:0;overflow:hidden;background:#000}video{display:block;width:100%;height:100%;object-fit:cover}</style></head><body><video src="og.mp4" poster="og.png" autoplay muted loop playsinline></video></body></html>\n'
"""The page an `X player card`_ embeds: og.mp4, muted and looping, over og.png.

.. _X player card: https://developer.x.com/en/docs/x-for-websites/cards/overview/player-card
"""
