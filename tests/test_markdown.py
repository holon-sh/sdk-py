from contextlib import asynccontextmanager
from pathlib import Path

from test_events import asynchronous
from test_serve import frontend_client

MARKDOWN = "text/markdown; charset=utf-8"
HTML = "text/html; charset=utf-8"


@asynccontextmanager
async def site(root: Path, files: dict[str, str | bytes]):
    root.mkdir()
    for name, contents in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_bytes(
            contents.encode() if isinstance(contents, str) else contents
        )
    async with frontend_client(root) as http:
        yield http


@asynchronous
async def test_a_pages_markdown_is_what_its_main_element_shows_a_reader(tmp_path):
    page = (
        "<nav>Menu</nav><main hidden>Loading</main>"
        '<main><h1>Home</h1><p hidden>Draft<p>Text</p><span aria-hidden="true">✓</span><script>run()</script></main>'
    )
    files = {
        "index.html": page,
        "body.html": "<html><head><title>Tab</title></head><body><h1>Body</h1></body></html>",
        "implicit.html": "<html><head><title>Tab</title></head><h1>Body</h1></html>",
    }
    async with site(tmp_path / "web", files) as http:
        assert (await http.get("/index.md")).text == "# Home\n\nText\n"
        assert (await http.get("/body.html.md")).text == "# Body\n"
        assert (await http.get("/implicit.html.md")).text == "# Body\n"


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
                response.headers["x-content-type-options"],
                response.text,
            ) == (200, kind, "Accept", "nosniff", body), accept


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
    async with site(tmp_path / "web", files) as http:
        for page, reference, markdown in [
            ("/", "./index.md", "# Home\n"),
            ("/docs", "./docs/index.md", "# Docs\n"),
            ("/docs/", "./index.md", "# Docs\n"),
            ("/about.html", "./about.html.md", "# About\n"),
            ("/guide/", "./index.md", "# Written\n"),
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
                response.headers.get("vary"),
                response.headers["x-content-type-options"],
                response.text,
            ) == (
                200,
                MARKDOWN,
                None,
                "nosniff",
                markdown,
            ), page
        response = await http.get("/guide/", headers={"accept": "text/markdown"})
        assert (response.headers["content-type"], response.text) == (
            MARKDOWN,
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
                response.headers.get("x-content-type-options"),
            ) == (
                404,
                kind,
                "Accept",
                "nosniff" if kind == MARKDOWN else None,
            ), f"{path} {accept}"
            assert (
                "index.md" not in response.text
                if home is None
                else home in response.text
            ), path
