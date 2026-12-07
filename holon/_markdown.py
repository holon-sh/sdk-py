"""A page's HTML as Markdown, and whether a request prefers it."""

from __future__ import annotations

import re

from bs4 import BeautifulSoup
from markdownify import MarkdownConverter

MARKDOWN_TYPE = "text/markdown"

_QVALUE = re.compile(r"0(\.\d{0,3})?|1(\.0{0,3})?")
_UNSHOWN = "head, script, style, template, noscript, [hidden], [aria-hidden=true]"


def prefers_markdown(accept: str) -> bool:
    """Whether a request's `Accept`_ prefers Markdown to HTML.

    By the quality of each one's most specific range, with a tie going to Markdown only when the field names it. A range
    whose weight is not a `qvalue`_ is dropped.

    .. _Accept: https://www.rfc-editor.org/rfc/rfc9110.html#section-12.5.1
    .. _qvalue: https://www.rfc-editor.org/rfc/rfc9110.html#section-12.4.2
    """
    qualities: dict[str, float] = {}
    for each in accept.split(","):
        kind, *parameters = (part.strip(" \t").lower() for part in each.split(";"))
        q = next((p.removeprefix("q=") for p in parameters if p.startswith("q=")), "1")
        if _QVALUE.fullmatch(q):
            qualities.setdefault(kind, float(q))

    wildcard = qualities.get("text/*", qualities.get("*/*", 0))
    markdown = qualities.get(MARKDOWN_TYPE, wildcard)
    html = qualities.get("text/html", wildcard)
    return markdown > 0 and (
        markdown > html or (markdown == html and MARKDOWN_TYPE in qualities)
    )


def markdown(html: str) -> str:
    """A page's Markdown: its `main`_ element, or else its body, without the elements a reader is not shown.

    .. _main: https://html.spec.whatwg.org/multipage/grouping-content.html#the-main-element
    """
    page = BeautifulSoup(html, "html5lib")
    for element in page.select(_UNSHOWN):
        element.decompose()
    root = page.find("main") or page.body or page
    return (
        MarkdownConverter(heading_style="atx", escape_misc=True)
        .convert_soup(root)
        .strip()
        + "\n"
    )
