"""A page's HTML as Markdown, and whether a request prefers it."""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from xml.dom.minidom import Element, Node

import html5lib

MARKDOWN_TYPE = "text/markdown; charset=utf-8"
CONVERTED_TYPE = MARKDOWN_TYPE + "; variant=GFM"
"""Markdown's media type with the charset that `RFC 7763 §2`_ requires, and the type of a converted page, whose tables are
GitHub Flavored Markdown's (`RFC 7764 §3.2`_).

.. _RFC 7763 §2: https://www.rfc-editor.org/rfc/rfc7763.html#section-2
.. _RFC 7764 §3.2: https://www.rfc-editor.org/rfc/rfc7764.html#section-3.2
"""

_QVALUE = re.compile(r"0(\.\d{0,3})?|1(\.0{0,3})?")
_WHITESPACE = re.compile(r"[ \t\n\f\r]+")
_SKIPPED = frozenset(
    [
        "head",
        "script",
        "style",
        "template",
        "noscript",
        "svg",
        "math",
        "canvas",
        "iframe",
        "object",
        "embed",
        "audio",
        "video",
        "input",
        "select",
        "textarea",
    ]
)
_CONTAINERS = frozenset(
    [
        "address",
        "article",
        "aside",
        "body",
        "details",
        "div",
        "dl",
        "dd",
        "dt",
        "fieldset",
        "figcaption",
        "figure",
        "footer",
        "form",
        "header",
        "hgroup",
        "li",
        "main",
        "menu",
        "nav",
        "search",
        "section",
        "summary",
    ]
)
_HEADING = re.compile(r"h([1-6])")


def prefers_markdown(accept: str) -> bool:
    """Whether a request's `Accept`_ prefers Markdown to HTML.

    By the quality of each one's most specific range, with a tie going to Markdown only when the field names it. A range
    whose weight is not a `qvalue`_ is dropped.

    .. _Accept: https://www.rfc-editor.org/rfc/rfc9110.html#section-12.5.1
    .. _qvalue: https://www.rfc-editor.org/rfc/rfc9110.html#section-12.4.2
    """
    ranges: list[tuple[str, float]] = []
    for each in accept.split(","):
        kind, *parameters = (part.strip(" \t").lower() for part in each.split(";"))
        q = next((p.removeprefix("q=") for p in parameters if p.startswith("q=")), "1")
        if _QVALUE.fullmatch(q):
            ranges.append((kind, float(q)))

    def quality(kind: str) -> tuple[float, bool]:
        major = kind.split("/")[0]
        for name in (kind, f"{major}/*", "*/*"):
            for found, q in ranges:
                if found == name:
                    return q, found == kind
        return 0, False

    markdown, named = quality("text/markdown")
    html, _ = quality("text/html")
    return markdown > 0 and (markdown > html or (markdown == html and named))


def markdown(html: str) -> str:
    document = html5lib.parse(html, treebuilder="dom", namespaceHTMLElements=False)
    head = _find(document, lambda element: element.tagName == "head")
    meta: list[tuple[str, Callable[[Element], bool], Callable[[Element], str]]] = [
        ("title", lambda e: e.tagName == "title", lambda e: _collapse(_text(e))),
        (
            "description",
            lambda e: (
                e.tagName == "meta"
                and (_attribute(e, "name") or "").lower() == "description"
            ),
            lambda e: _attribute(e, "content") or "",
        ),
        (
            "canonical",
            lambda e: e.tagName == "link" and "canonical" in _tokens(e, "rel"),
            lambda e: _attribute(e, "href") or "",
        ),
    ]
    fields = []
    for name, matches, value in meta:
        element = head and _find(head, matches)
        if element:
            fields.append(f"{name}: {json.dumps(value(element), ensure_ascii=False)}")
    root = _find(document, lambda e: e.tagName == "main" and _rendered(e)) or _find(
        document, lambda e: e.tagName == "body"
    )
    body = "\n\n".join(_blocks(root)) if root else ""
    front = "---\n" + "\n".join(fields) + "\n---" if fields else ""
    return "\n\n".join(part for part in (front, body) if part) + "\n"


def _attribute(element: Element, name: str) -> str | None:
    return element.getAttribute(name) if element.hasAttribute(name) else None


def _tokens(element: Element, name: str) -> list[str]:
    return [
        each
        for each in _WHITESPACE.split((_attribute(element, name) or "").lower())
        if each
    ]


def _find(node: Node, matches: Callable[[Element], bool]) -> Element | None:
    for child in node.childNodes:
        if not isinstance(child, Element):
            continue
        if matches(child):
            return child
        if found := _find(child, matches):
            return found
    return None


def _shown(element: Element) -> bool:
    """Whether an element is rendered: not one of the skipped kinds, and not `hidden`_ or `aria-hidden`_.

    .. _hidden: https://html.spec.whatwg.org/multipage/interaction.html#the-hidden-attribute
    .. _aria-hidden: https://www.w3.org/TR/wai-aria-1.2/#aria-hidden
    """
    return (
        element.tagName not in _SKIPPED
        and _attribute(element, "hidden") is None
        and _attribute(element, "aria-hidden") != "true"
    )


def _rendered(element: Element) -> bool:
    """Whether an element and every element around it are shown: a page may hold several `main`_ elements but shows one.

    .. _main: https://html.spec.whatwg.org/multipage/grouping-content.html#the-main-element
    """
    parent = element.parentNode
    return _shown(element) and (not isinstance(parent, Element) or _rendered(parent))


def _text(node: Node) -> str:
    if node.nodeType == Node.TEXT_NODE:
        return str(getattr(node, "data", ""))
    if isinstance(node, Element) and node.tagName == "br":
        return "\n"
    return "".join(_text(child) for child in node.childNodes)


def _block(name: str) -> bool:
    return (
        name in _CONTAINERS
        or name in ("p", "hr", "pre", "blockquote", "ul", "ol", "table", "tr")
        or bool(_HEADING.fullmatch(name))
    )


def _words(node: Node) -> str:
    return (
        _escape(_WHITESPACE.sub(" ", _text(node)))
        if node.nodeType == Node.TEXT_NODE
        else ""
    )


def _blocks(node: Node) -> list[str]:
    out: list[str] = []
    inline = ""

    def flush() -> None:
        nonlocal inline
        paragraph = "\\\n".join(_lines(inline))
        if paragraph:
            out.append(_guard(paragraph))
        inline = ""

    for child in node.childNodes:
        if not isinstance(child, Element):
            inline += _words(child)
            continue
        if not _shown(child):
            continue
        block = _block_of(child)
        if block is None:
            inline += _inline_of(child, False)
            continue
        flush()
        out.extend(block)
    flush()
    return out


def _block_of(element: Element) -> list[str] | None:
    name = element.tagName
    if heading := _HEADING.fullmatch(name):
        content = " ".join(_lines(_inline_of(element, False)))
        return [f"{'#' * int(heading[1])} {content}"] if content else []
    if name == "p" or name in _CONTAINERS:
        return _blocks(element)
    if name == "hr":
        return ["***"]
    if name == "pre":
        return [_fenced(element)] if _collapse(_text(element)) else []
    if name == "blockquote":
        quoted = "\n\n".join(_blocks(element))
        return (
            ["\n".join(f"> {line}" if line else ">" for line in quoted.split("\n"))]
            if quoted
            else []
        )
    if name in ("ul", "ol"):
        items = [
            c
            for c in element.childNodes
            if isinstance(c, Element) and c.tagName == "li" and _shown(c)
        ]
        rendered = []
        for index, item in enumerate(items):
            marker = f"{index + 1}. " if name == "ol" else "- "
            item_lines = "\n\n".join(_blocks(item)).split("\n")
            rendered.append(
                "\n".join(
                    marker + line
                    if at == 0
                    else " " * len(marker) + line
                    if line
                    else ""
                    for at, line in enumerate(item_lines)
                )
            )
        return ["\n".join(rendered)] if rendered else []
    if name == "table":
        return _table(element)
    return None


def _inline_of(node: Element, cell: bool) -> str:
    def content() -> str:
        return "".join(
            (_inline_of(child, cell) if _shown(child) else "")
            if isinstance(child, Element)
            else _words(child)
            for child in node.childNodes
        )

    name = node.tagName
    if name == "br":
        return "\n"
    if name == "img":
        alt = _collapse(_attribute(node, "alt") or "")
        src = _attribute(node, "src")
        return (
            f"![{_escape(alt)}]({_destination(src)})" if alt and src is not None else ""
        )
    if name == "code":
        code = _collapse(_text(node))
        return _span(code.replace("|", "\\|") if cell else code) if code else ""
    if name == "a":
        href = _attribute(node, "href")
        label = " ".join(_lines(content())) or _escape(
            _collapse(_attribute(node, "aria-label") or "")
        )
        if href is None:
            return label
        return f"[{label}]({_destination(href)})" if label else ""
    return f" {content()} " if _block(name) else content()


def _table(element: Element) -> list[str]:
    rows: list[Element] = []

    def collect(node: Node) -> None:
        for child in node.childNodes:
            if not isinstance(child, Element) or not _shown(child):
                continue
            if child.tagName == "tr":
                rows.append(child)
            elif child.tagName in ("thead", "tbody", "tfoot"):
                collect(child)

    collect(element)
    cells = [
        [
            " ".join(_lines(_inline_of(cell, True)))
            for cell in row.childNodes
            if isinstance(cell, Element)
            and cell.tagName in ("td", "th")
            and _shown(cell)
        ]
        for row in rows
    ]
    width = max((len(row) for row in cells), default=0)
    if not width:
        return []

    def line(row: list[str]) -> str:
        return (
            "| "
            + " | ".join(row[at] if at < len(row) else "" for at in range(width))
            + " |"
        )

    header, *body = cells
    return ["\n".join([line(header), line(["---"] * width), *map(line, body)])]


def _fenced(pre: Element) -> str:
    """A fenced code block (`CommonMark §4.5`_) in the language a ``language-`` class names (`HTML §4.5.15`_).

    .. _CommonMark §4.5: https://spec.commonmark.org/0.31.2/#fenced-code-blocks
    .. _HTML §4.5.15: https://html.spec.whatwg.org/multipage/text-level-semantics.html#the-code-element
    """
    code = _find(pre, lambda e: e.tagName == "code")
    classes = _tokens(pre, "class") + (_tokens(code, "class") if code else [])
    language = next(
        (name[len("language-") :] for name in classes if name.startswith("language-")),
        "",
    )
    content = re.sub(r"\n\Z", "", _text(pre))
    fence = "`" * max([3, *(len(run) + 1 for run in re.findall(r"`+", content))])
    return f"{fence}{language}\n{content}\n{fence}"


def _span(code: str) -> str:
    """A `code span`_, fenced by more backticks than any run inside it.

    .. _code span: https://spec.commonmark.org/0.31.2/#code-spans
    """
    fence = "`" * max([1, *(len(run) + 1 for run in re.findall(r"`+", code))])
    pad = " " if code.startswith("`") or code.endswith("`") else ""
    return f"{fence}{pad}{code}{pad}{fence}"


def _destination(href: str) -> str:
    """A `link destination`_, between angle brackets when it holds what a bare one cannot.

    .. _link destination: https://spec.commonmark.org/0.31.2/#link-destination
    """
    url = re.sub(r"[\r\n]", "", href)
    if re.search(r"[\x00-\x20\x7f()<>\\]", url) or url == "":
        return "<" + re.sub(r"[<>\\]", lambda m: "\\" + m[0], url) + ">"
    return url


def _collapse(value: str) -> str:
    """Text with its `ASCII whitespace`_ stripped and collapsed.

    .. _ASCII whitespace: https://infra.spec.whatwg.org/#strip-and-collapse-ascii-whitespace
    """
    return _WHITESPACE.sub(" ", value).strip(" ")


def _lines(inline: str) -> list[str]:
    return [line for line in map(_collapse, inline.split("\n")) if line]


def _escape(value: str) -> str:
    """Text with every character CommonMark could read as markup escaped (`CommonMark §2.4`_).

    .. _CommonMark §2.4: https://spec.commonmark.org/0.31.2/#backslash-escapes
    """
    return re.sub(r"[\\`*_\[\]<>#|&~!]", lambda m: "\\" + m[0], value)


def _guard(paragraph: str) -> str:
    """A paragraph that reads as text where its first characters would start a `list item`_ or a `thematic break`_.

    .. _list item: https://spec.commonmark.org/0.31.2/#list-items
    .. _thematic break: https://spec.commonmark.org/0.31.2/#thematic-breaks
    """
    return re.sub(r"^(\d+)([.)])", r"\1\\\2", re.sub(r"^([-+])", r"\\\1", paragraph))
