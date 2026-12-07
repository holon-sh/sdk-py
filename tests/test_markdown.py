import json
from contextlib import asynccontextmanager
from pathlib import Path

from test_events import asynchronous
from test_serve import frontend_client

MARKDOWN = "text/markdown; charset=utf-8; variant=GFM"
HTML = "text/html; charset=utf-8"


@asynccontextmanager
async def site(root: Path, files: dict[str, str]):
    root.mkdir()
    for name, text in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(text)
    async with frontend_client(root) as http:
        yield http


@asynchronous
async def test_a_page_converts_to_markdown_by_the_same_rules_in_every_holon_sdk(
    tmp_path,
):
    cases = json.loads((Path(__file__).parent / "fixtures/markdown.json").read_text())
    async with site(
        tmp_path / "web", {f"{at}.html": case["html"] for at, case in enumerate(cases)}
    ) as http:
        for at, case in enumerate(cases):
            assert (await http.get(f"/{at}.html.md")).text == case["markdown"], case[
                "rule"
            ]


@asynchronous
async def test_a_request_gets_a_pages_markdown_when_its_accept_prefers_markdown_to_html(
    tmp_path,
):
    files = {"index.html": "<h1>Home</h1>", "index.md/index.html": "<h1>Other</h1>"}
    async with site(tmp_path / "web", files) as http:
        for accept, kind in [
            ("text/markdown", MARKDOWN),
            ("*/*", HTML),
            ("text/html, text/markdown", MARKDOWN),
            ("text/html, text/markdown;q=0.5", HTML),
            ("text/markdown;q=0", HTML),
            ("text/*;q=0.9, text/markdown;q=0.2", HTML),
            (
                "text/html, text/markdown;q=invalid, text/markdown, text/markdown;q=0",
                MARKDOWN,
            ),
        ]:
            response = await http.get("/", headers={"accept": accept})
            body = "# Home\n" if kind == MARKDOWN else "<h1>Home</h1>"
            assert (
                response.status_code,
                response.headers["content-type"],
                response.headers["vary"],
                response.text,
            ) == (200, kind, "Accept", body), accept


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
    }
    authored = "text/markdown; charset=utf-8"
    async with site(tmp_path / "web", files) as http:
        for page, reference, kind, markdown in [
            ("/", "./index.md", MARKDOWN, "# Home\n"),
            ("/docs", "./docs/index.md", MARKDOWN, "# Docs\n"),
            ("/docs/", "./index.md", MARKDOWN, "# Docs\n"),
            ("/about.html", "./about.html.md", MARKDOWN, "# About\n"),
            ("/guide/", "./index.md", authored, "# Written\n"),
        ]:
            html = await http.get(page, headers={"accept": "text/html"})
            alternate = html.links["alternate"]
            assert (alternate["url"], alternate["type"]) == (
                reference,
                "text/markdown",
            ), page
            response = await http.get(html.url.join(alternate["url"]))
            assert (
                response.status_code,
                response.headers["content-type"],
                response.text,
            ) == (
                200,
                kind,
                markdown,
            ), page
        response = await http.get("/guide/", headers={"accept": "text/markdown"})
        assert (response.headers["content-type"], response.text) == (
            authored,
            "# Written\n",
        )
        assert (await http.get("/docs.md")).status_code == 404


@asynchronous
async def test_a_404_explains_itself_in_markdown_to_a_request_that_prefers_it_with_a_relative_link_to_the_home_pages_markdown(
    tmp_path,
):
    async with (
        site(tmp_path / "home", {"index.html": "<h1>Home</h1>"}) as with_home,
        site(tmp_path / "away", {"about.html": "<h1>About</h1>"}) as without_home,
    ):
        for http, path, accept, kind, home in [
            (with_home, "/a/b/missing", "text/markdown", MARKDOWN, "(../../index.md)"),
            (with_home, "/missing", "text/markdown", MARKDOWN, "(./index.md)"),
            (without_home, "/missing", "text/markdown", MARKDOWN, None),
            (with_home, "/missing", "text/html", None, None),
        ]:
            response = await http.get(path, headers={"accept": accept})
            assert (
                response.status_code,
                response.headers.get("content-type"),
                response.headers["vary"],
            ) == (
                404,
                kind,
                "Accept",
            ), f"{path} {accept}"
            if kind == MARKDOWN:
                assert response.text.startswith(
                    "# Not found\n\nThere is no page at this address."
                )
            else:
                assert response.text == ""
            assert (
                "index.md" not in response.text
                if home is None
                else home in response.text
            ), path
