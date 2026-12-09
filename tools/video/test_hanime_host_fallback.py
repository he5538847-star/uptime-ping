import importlib
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import video_reader as vr

SEARCH_HTML = """
<div title="Test Anime Ep 1">
  <a href="https://hanimeone.me/watch?v=12345">
    <img class="main-thumb" src="https://img.example/12345.jpg" />
    <div class="duration">12:34</div>
  </a>
</div>
"""

DETAIL_HTML = """
<meta property="og:title" content="Test Anime Ep 1 - Hanime1.me" />
<meta property="og:image" content="https://img.example/12345.jpg" />
<meta property="og:video:duration" content="754" />
<meta property="og:description" content="Sample description" />
<div>觀看次數：1.2萬次&nbsp;&nbsp;2026-01-01</div>
<div class="single-video-tag">#裏番</div>
<source src="https://cdn.example/12345_720.mp4" type="video/mp4" size="720" />
"""


@pytest.fixture(autouse=True)
def _reset_hanime_state(monkeypatch):
    monkeypatch.delenv("HANIME_HOST", raising=False)
    monkeypatch.delenv("HANIME_FALLBACK_HOSTS", raising=False)
    importlib.reload(vr)
    vr._cache.clear()
    yield
    vr._cache.clear()


def test_default_hosts():
    assert vr.HANIME_HOST == "https://hanimeone.me"
    assert vr.HANIME_HOSTS == ["https://hanimeone.me", "https://hanime1.me"]


def test_fallback_on_403_remembers_working_host_and_switches_back(monkeypatch):
    calls = []
    blocked = {"https://hanimeone.me"}

    def fake_fetch(url, referer=None):
        calls.append(url)
        for host in blocked:
            if url.startswith(host + "/"):
                raise vr.SourceError(f"{host} 403", http_status=403)
        if "/search?" in url:
            return SEARCH_HTML
        return DETAIL_HTML

    monkeypatch.setattr(vr, "fetch", fake_fetch)

    res = vr.hanime_search(q="test", genre="裏番")
    assert len(res["items"]) == 1
    assert res["items"][0]["id"] == "12345"
    assert calls == [
        "https://hanimeone.me/search?query=test&genre=%E8%A3%8F%E7%95%AA",
        "https://hanime1.me/search?query=test&genre=%E8%A3%8F%E7%95%AA",
    ]
    assert vr._hanime_host == "https://hanime1.me"

    # Next request starts with remembered working host and builds origin from it.
    calls.clear()
    detail = vr.hanime_detail("12345")
    assert calls == ["https://hanime1.me/watch?v=12345"]
    assert detail["title"] == "Test Anime Ep 1"
    assert detail["origin"] == "https://hanime1.me/watch?v=12345"

    # Vice versa: if hanime1.me later returns 403, hanimeone.me is tried and remembered.
    calls.clear()
    vr._cache.clear()
    blocked.clear()
    blocked.add("https://hanime1.me")
    detail2 = vr.hanime_detail("12345")
    assert calls == [
        "https://hanime1.me/watch?v=12345",
        "https://hanimeone.me/watch?v=12345",
    ]
    assert vr._hanime_host == "https://hanimeone.me"
    assert detail2["origin"] == "https://hanimeone.me/watch?v=12345"


def test_all_403_raises_original_error(monkeypatch):
    calls = []

    def fake_fetch(url, referer=None):
        calls.append(url)
        host = url.split("/")[2]
        raise vr.SourceError(f"{host} 403", http_status=403)

    monkeypatch.setattr(vr, "fetch", fake_fetch)

    with pytest.raises(vr.SourceError) as exc_info:
        vr.hanime_search(q="blocked", genre="裏番")

    assert exc_info.value.http_status == 403
    assert "hanimeone.me 403" in str(exc_info.value)
    assert len(calls) == 2
    assert calls[0].startswith("https://hanimeone.me/")
    assert calls[1].startswith("https://hanime1.me/")


def test_non_403_error_does_not_fallback(monkeypatch):
    calls = []

    def fake_fetch(url, referer=None):
        calls.append(url)
        raise vr.SourceError("hanimeone.me 502", http_status=502)

    monkeypatch.setattr(vr, "fetch", fake_fetch)

    with pytest.raises(vr.SourceError) as exc_info:
        vr.hanime_detail("99999")

    assert exc_info.value.http_status == 502
    assert calls == ["https://hanimeone.me/watch?v=99999"]


def test_env_hanime_host_override_and_dedup(monkeypatch):
    monkeypatch.setenv("HANIME_HOST", "https://custom.hanime.example/")
    monkeypatch.setenv("HANIME_FALLBACK_HOSTS", "https://hanime1.me, https://custom.hanime.example")
    importlib.reload(vr)
    vr._cache.clear()

    assert vr.HANIME_HOST == "https://custom.hanime.example"
    assert vr.HANIME_HOSTS == ["https://custom.hanime.example", "https://hanime1.me"]

    calls = []

    def fake_fetch(url, referer=None):
        calls.append(url)
        return DETAIL_HTML

    monkeypatch.setattr(vr, "fetch", fake_fetch)
    detail = vr.hanime_detail("12345")
    assert calls == ["https://custom.hanime.example/watch?v=12345"]
    assert detail["origin"] == "https://custom.hanime.example/watch?v=12345"
