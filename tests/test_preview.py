import pytest
from bs4 import BeautifulSoup
from test_events import asynchronous
from test_markdown import site


def png(width: int, height: int) -> bytes:
    return (
        bytes.fromhex("89504e470d0a1a0a0000000d49484452")
        + width.to_bytes(4)
        + height.to_bytes(4)
        + bytes(2)
    )


def page(head: str) -> str:
    return f'<html><head><title>Board</title><meta name="description" content="Draw &amp; &quot;share&quot;">{head}</head><body></body></html>'


FORWARDED = {"x-forwarded-proto": "https", "x-forwarded-host": "board.example"}
TEXT = [
    ("og:type", "website"),
    ("og:title", "Board"),
    ("og:description", 'Draw & "share"'),
    ("og:url", "https://board.example/docs/"),
]
IMAGE = [
    ("og:image", "https://board.example/og.png"),
    ("og:image:type", "image/png"),
    ("og:image:width", "1200"),
    ("og:image:height", "630"),
]


@pytest.mark.parametrize(
    "files, head, expected, player_status, headers",
    [
        pytest.param(
            {"og.png": png(1200, 630), "og.mp4": "video"},
            "",
            [
                *TEXT,
                *IMAGE,
                ("og:video", "https://board.example/og.mp4"),
                ("og:video:type", "video/mp4"),
                ("og:video:width", "1200"),
                ("og:video:height", "630"),
                ("twitter:card", "player"),
                ("twitter:image", "https://board.example/og.png"),
                ("twitter:player", "https://board.example/og-player.html"),
                ("twitter:player:width", "1200"),
                ("twitter:player:height", "630"),
                ("twitter:player:stream", "https://board.example/og.mp4"),
                ("twitter:player:stream:content_type", "video/mp4"),
            ],
            200,
            FORWARDED,
            id="image-and-video",
        ),
        pytest.param(
            {"og.png": png(1200, 630)},
            "",
            [
                *TEXT,
                *IMAGE,
                ("twitter:card", "summary_large_image"),
                ("twitter:image", "https://board.example/og.png"),
            ],
            404,
            {},
            id="image-only",
        ),
        pytest.param(
            {"og.png": png(1200, 630), "og.mp4": "video"},
            '<meta property="og:title" content="Mine">'
            '<meta property="og:image" content="https://cdn.example/mine.png">'
            '<meta property="og:image:width" content="320">',
            [
                TEXT[0],
                TEXT[2],
                TEXT[3],
                ("og:title", "Mine"),
                ("og:image", "https://cdn.example/mine.png"),
                ("og:image:width", "320"),
                ("twitter:card", "summary_large_image"),
            ],
            None,
            FORWARDED,
            id="authored-media",
        ),
        pytest.param({"og.mp4": "video"}, "", [], 404, {}, id="no-image"),
    ],
)
@asynchronous
async def test_a_page_gets_the_link_preview_tags_it_lacks(
    tmp_path, files, head, expected, player_status, headers
):
    async with site(tmp_path / "web", {"docs/index.html": page(head), **files}) as http:
        url = "/docs/" if headers else "https://board.example/docs/"
        response = await http.get(url, headers=headers)
        assert response.status_code == 200
        parsed = BeautifulSoup(response.text, "html5lib")
        pairs = [
            (meta.get("property", meta.get("name")), meta.get("content"))
            for meta in parsed.select(
                'head meta[property^="og:"], head meta[name^="twitter:"]'
            )
        ]
        assert sorted(pairs) == sorted(expected)
        names = [name for name, _ in pairs]
        for root in ("og:image", "og:video", "twitter:player"):
            group = [name for name, _ in expected if name == root or name.startswith(root + ":")]
            if group:
                start = names.index(root)
                assert names[start : start + len(group)] == group
        if player_status is not None:
            player = await http.get(dict(pairs).get("twitter:player", "/og-player.html"))
            assert player.status_code == player_status
            if player_status == 200:
                video = BeautifulSoup(player.text, "html5lib").find("video")
                assert video is not None
                assert (video["src"], video["poster"]) == ("og.mp4", "og.png")


@asynchronous
async def test_html_without_injected_tags_keeps_its_bytes_and_supports_ranges(tmp_path):
    original = (
        b'<head><meta charset="windows-1252">\r\n'
        b'<meta property="og:type" content="website">'
        b'<meta property="og:url" content="http://app/">'
        b'<meta property="og:image" content="http://app/og.png">'
        b'<meta name="twitter:card" content="summary_large_image">'
        b'</head><body>Caf\xe9</body>'
    )
    async with site(
        tmp_path / "web", {"index.html": original, "og.png": png(1200, 630)}
    ) as http:
        response = await http.get("/")
        assert response.content == original
        assert response.headers["etag"]
        partial = await http.get("/", headers={"range": "bytes=0-4"})
        assert (partial.status_code, partial.content) == (206, original[:5])
