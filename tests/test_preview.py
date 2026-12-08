from collections.abc import Callable

from test_events import asynchronous
from test_markdown import site


def png(width: int, height: int) -> bytes:
    return (
        bytes.fromhex("89504e470d0a1a0a0000000d49484452")
        + width.to_bytes(4)
        + height.to_bytes(4)
        + bytes(2)
    )


def tags(pairs: list[tuple[str, str]]) -> str:
    return "".join(
        f'<meta {"property" if name.startswith("og:") else "name"}="{name}" content="{content}">'
        for name, content in pairs
    )


ABOUT = '<title>Board</title><meta name="description" content="Draw &amp; &quot;share&quot;">'
FORWARDED = {
    "x-forwarded-proto": "https, http",
    "x-forwarded-host": "board.example, gateway.internal",
    "x-forwarded-prefix": "/board/",
}
TEXT = [
    ("og:type", "website"),
    ("og:title", "Board"),
    ("og:description", "Draw &#38; &#34;share&#34;"),
    ("og:url", "https://board.example/board/docs/"),
]
IMAGE = [
    ("og:image", "https://board.example/board/og.png"),
    ("og:image:width", "1200"),
    ("og:image:height", "630"),
]


@asynchronous
async def test_a_page_gets_the_link_preview_tags_it_lacks_for_its_og_png_and_og_mp4_first_in_its_head_and_xs_player_page(
    tmp_path,
):
    cases: list[
        tuple[
            str,
            dict[str, str | bytes],
            Callable[[str], str],
            list[tuple[str, str]],
            int,
        ]
    ] = [
        (
            "image and video",
            {"og.png": png(1200, 630), "og.mp4": "video"},
            lambda head: (
                f'<?xml version=1.0?><!doctype html><!-- <head> --><html lang="en"><head>{head}{ABOUT}<script>const end = "</head>";</script></head><body></body></html>'
            ),
            [
                *TEXT,
                *IMAGE,
                ("og:video", "https://board.example/board/og.mp4"),
                ("og:video:type", "video/mp4"),
                ("twitter:card", "player"),
                ("twitter:player", "https://board.example/board/og-player.html"),
                ("twitter:player:width", "1200"),
                ("twitter:player:height", "630"),
                ("twitter:player:stream", "https://board.example/board/og.mp4"),
                ("twitter:player:stream:content_type", "video/mp4"),
            ],
            200,
        ),
        (
            "image only, in a head without tags of its own",
            {"og.png": png(1200, 630)},
            lambda head: f"<!doctype html><html>{head}{ABOUT}<p>Draw</p></html>",
            [*TEXT, *IMAGE, ("twitter:card", "summary_large_image")],
            404,
        ),
        (
            "the page's own title, and its own image instead of any media",
            {"og.png": png(1200, 630), "og.mp4": "video"},
            lambda head: (
                f"<head>{head}{ABOUT}{tags([('og:title', 'Mine'), ('og:image', 'https://cdn.example/mine.png')])}</head>"
            ),
            [TEXT[0], TEXT[2], TEXT[3], ("twitter:card", "summary_large_image")],
            200,
        ),
        (
            "no image",
            {"og.mp4": "video"},
            lambda head: f"<head>{head}{ABOUT}</head>",
            [],
            404,
        ),
    ]
    for number, (name, files, page, added, player) in enumerate(cases):
        async with site(
            tmp_path / str(number), {"docs/index.html": page(""), **files}
        ) as http:
            response = await http.get("/docs/", headers=FORWARDED)
            assert response.text == page(tags(added)), name
            assert (await http.get("/og-player.html")).status_code == player, name
