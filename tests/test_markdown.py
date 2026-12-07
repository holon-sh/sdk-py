import json
from contextlib import asynccontextmanager
from pathlib import Path

import httpx2
from mcp.server import MCPServer
from test_events import asynchronous

from holon.serve import App, _asgi

MARKDOWN = "text/markdown; charset=utf-8; variant=GFM"
HTML = "text/html; charset=utf-8"


@asynccontextmanager
async def site(root: Path, files: dict[str, str]):
    root.mkdir()
    for name, text in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(text)
    app = _asgi(App(MCPServer("site"), root))
    async with httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=app), base_url="http://app"
    ) as http:

        async def get(path: str, accept: str | None = None):
            response = await http.get(
                path, headers={} if accept is None else {"accept": accept}
            )
            header = response.headers.get
            return {
                "status": response.status_code,
                "type": header("content-type"),
                "vary": header("vary"),
                "link": header("link"),
                "body": response.text,
            }

        yield get


@asynchronous
async def test_a_page_converts_to_markdown_by_the_same_rules_in_every_holon_sdk(
    tmp_path,
):
    cases = json.loads((Path(__file__).parent / "fixtures/markdown.json").read_text())
    async with site(
        tmp_path / "web", {f"{at}.html": case["html"] for at, case in enumerate(cases)}
    ) as get:
        for at, case in enumerate(cases):
            assert (await get(f"/{at}.html.md"))["body"] == case["markdown"], case[
                "rule"
            ]


@asynchronous
async def test_a_request_gets_a_pages_markdown_when_its_accept_prefers_markdown_to_html(
    tmp_path,
):
    async with site(tmp_path / "web", {"index.html": "<h1>Home</h1>"}) as get:
        for accept, kind in [
            ("text/markdown", MARKDOWN),
            ("*/*", HTML),
            ("text/markdown, text/html", MARKDOWN),
            ("text/html, text/markdown;q=0.5", HTML),
            ("text/markdown;q=0", HTML),
        ]:
            response = await get("/", accept)
            assert (response["type"], response["vary"]) == (kind, "Accept"), accept


@asynchronous
async def test_an_html_page_links_to_its_markdown_twin_which_a_md_path_serves_and_an_apps_own_md_file_is_its_twin(
    tmp_path,
):
    files = {
        "index.html": "<h1>Home</h1>",
        "docs/index.html": "<h1>Docs</h1>",
        "about.html": "<h1>About</h1>",
        "guide/index.html": "<h1>Guide</h1>",
        "guide/index.md": "# Written\n",
        "data.txt": "text",
    }
    async with site(tmp_path / "web", files) as get:
        for page, reference, twin, markdown in [
            ("/", "<index.md>", "/index.md", "# Home\n"),
            ("/docs", "<docs/index.md>", "/docs/index.md", "# Docs\n"),
            ("/about.html", "<about.html.md>", "/about.html.md", "# About\n"),
        ]:
            assert (await get(page, "text/html"))[
                "link"
            ] == f'{reference}; rel="alternate"; type="text/markdown"', page
            response = await get(twin)
            assert (response["status"], response["type"], response["body"]) == (
                200,
                MARKDOWN,
                markdown,
            ), twin
        for path in ["/guide/", "/guide/index.md"]:
            response = await get(path, "text/markdown")
            assert (response["type"], response["body"]) == (
                "text/markdown; charset=utf-8",
                "# Written\n",
            ), path
        for path in ["/docs.md", "/data.txt.md"]:
            assert (await get(path))["status"] == 404, path
        assert (await get("/data.txt", "text/markdown"))[
            "type"
        ] == "text/plain; charset=utf-8"


@asynchronous
async def test_a_404_explains_itself_in_markdown_to_a_request_that_prefers_it_with_a_relative_link_to_the_home_pages_markdown(
    tmp_path,
):
    async with (
        site(tmp_path / "home", {"index.html": "<h1>Home</h1>"}) as with_home,
        site(tmp_path / "away", {"about.html": "<h1>About</h1>"}) as without_home,
    ):
        for get, path, accept, kind, home in [
            (with_home, "/a/b/missing", "text/markdown", MARKDOWN, "(../../index.md)"),
            (with_home, "/missing", "text/markdown", MARKDOWN, "(./index.md)"),
            (without_home, "/missing", "text/markdown", MARKDOWN, None),
            (with_home, "/missing", "text/html", None, None),
        ]:
            response = await get(path, accept)
            assert (response["status"], response["type"], response["vary"]) == (
                404,
                kind,
                "Accept",
            ), f"{path} {accept}"
            linked = (
                "index.md" not in response["body"]
                if home is None
                else home in response["body"]
            )
            assert linked, f"{path} {accept}"
