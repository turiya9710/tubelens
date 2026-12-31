"""Offline test harness for tubelens: fakes for YouTube (transcripts + Data API),
Claude and R2, so every pipeline path can be exercised without network access."""
import hashlib
import json
import re
import sys
from collections import Counter
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import tubelens  # noqa: E402
from youtube_transcript_api._errors import NoTranscriptFound  # noqa: E402

LONG = "word " * 200  # 1000 chars, above MIN_TRANSCRIPT_CHARS

GOOD_REPLY = (
    "THESIS: Sleep drives recovery.\nCLAIMS:\n- 8h is best\nMODELS: circadian rhythm\n"
    "TOPICS: sleep, health, recovery\n\nNAME: SleepScience\nCATEGORY: Health\nLANGUAGE: en"
)


class FakeTranscript:
    def __init__(self, code, generated, text=LONG):
        self.language_code, self.language, self.is_generated = code, code, generated
        self.translation_languages, self._text = [], text

    @property
    def is_translatable(self):
        return bool(self.translation_languages)

    def fetch(self):
        return SimpleNamespace(snippets=[SimpleNamespace(text=self._text)])


class FakeList:
    def __init__(self, tracks):
        self.tracks = tracks

    def __iter__(self):
        return iter(self.tracks)

    def __str__(self):
        return "tracks"

    def _find(self, langs, generated):
        for t in self.tracks:
            if t.is_generated == generated and t.language_code in langs:
                return t
        raise NoTranscriptFound("vid", langs, self)

    def find_manually_created_transcript(self, langs):
        return self._find(langs, False)

    def find_generated_transcript(self, langs):
        return self._find(langs, True)


class FakeYouTube:
    """scripts[video_id] = list of behaviours, consumed one per list() call (last repeats):
    an Exception instance (raised), a list of FakeTranscript (returned), or a callable."""

    def __init__(self):
        self.scripts, self.calls = {}, Counter()

    def list(self, video_id):
        self.calls[video_id] += 1
        script = self.scripts.get(video_id) or [[FakeTranscript("en", False)]]
        beh = script[min(self.calls[video_id], len(script)) - 1]
        if callable(beh):
            beh = beh()
        if isinstance(beh, Exception):
            raise beh
        return FakeList(beh)


class FakeLLM:
    def __init__(self):
        self.calls = Counter()
        self.analysis = lambda title, n: GOOD_REPLY  # (title, nth call for that title) -> reply text
        self.fail = None  # exception to raise on every call

    @property
    def messages(self):
        return self

    def create(self, model, max_tokens, messages):
        if self.fail:
            raise self.fail
        content = messages[0]["content"]
        text = content if isinstance(content, str) else " ".join(b["text"] for b in content)
        if "Pick the single best category" in text:
            out = "Health"
        elif "short file name" in text:
            out = "SleepScience"
        elif "expert content summarizer" in text:
            out = "## Overview\nDetailed summary text."
        elif "synthesizing an entire YouTube channel" in text:
            out = "1. CHANNEL THESIS\nSynthesis text."
        elif "NAME:" in text and "CATEGORY:" in text:
            vid_title = re.search(r"(Title \S+) \(", text).group(1)
            self.calls[vid_title] += 1
            out = self.analysis(vid_title, self.calls[vid_title])
        else:  # legacy MAP prompt
            out = "THESIS: x\nCLAIMS:\n- y\nMODELS: z\nTOPICS: a, b"
        return SimpleNamespace(content=[SimpleNamespace(type="text", text=out)], stop_reason="end_turn")


class FakeS3:
    def __init__(self):
        self.objects, self.puts, self.failures = {}, Counter(), []

    def put_object(self, Bucket, Key, Body, ContentType):
        self.puts[Key] += 1
        if self.failures:
            exc = self.failures.pop(0)
            if exc:
                raise exc
        self.objects[Key] = Body
        return {"ETag": '"' + hashlib.md5(Body).hexdigest() + '"'}


class S3Error(Exception):
    def __init__(self, code):
        super().__init__(code)
        self.response = {"Error": {"Code": code}}


class Env:
    pass


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(tubelens, "load_dotenv", lambda *a, **kw: False)  # isolate tests from repo .env
    for k in ("WEBSHARE_PROXY_USERNAME", "WEBSHARE_PROXY_PASSWORD"):
        monkeypatch.delenv(k, raising=False)
    for k, v in {"ANTHROPIC_API_KEY": "x", "YOUTUBE_API_KEY": "k", "R2_BUCKET": "bkt", "R2_ACCESS_KEY_ID": "a",
                 "R2_SECRET_ACCESS_KEY": "s", "R2_ACCOUNT_ID": "acc", "R2_FOLDER": "tubelens"}.items():
        monkeypatch.setenv(k, v)
    e = Env()
    e.tmp, e.yt, e.llm, e.s3 = tmp_path, FakeYouTube(), FakeLLM(), FakeS3()
    e.api_calls, e.missing = Counter(), set()

    def fake_fetch_videos(ids, key):
        e.api_calls["videos"] += 1
        return {i: {"id": i, "snippet": {"title": f"Title {i}", "channelId": "UC1", "channelTitle": "Chan Title",
                                         "publishedAt": "2025-01-02T03:04:05Z"},
                    "contentDetails": {"duration": "PT10M5S"}} for i in ids if i not in e.missing}

    monkeypatch.setattr(tubelens, "api_fetch_videos", fake_fetch_videos)
    monkeypatch.setattr(tubelens, "api_channel_handles", lambda ids, key: {"UC1": "chanhandle"})
    monkeypatch.setattr(tubelens, "_get_transcript_api", lambda direct=False: e.yt)
    monkeypatch.setattr(tubelens, "make_client", lambda: e.llm)
    monkeypatch.setattr(tubelens, "_r2_client", lambda cfg: e.s3)
    monkeypatch.setattr(tubelens, "RETRY_BASE_SLEEP", 0.001)
    monkeypatch.setattr(tubelens, "BLOCK_RETRY_SLEEP", 0.001)
    tubelens._NOTICES_SHOWN.clear()

    def run(*argv, fast=True):
        extra = ["--delay", "0", "--jitter", "0", "--retry-cooldown", "0"] if fast else []
        monkeypatch.setattr(sys, "argv", ["tubelens.py", *argv, *extra])
        try:
            tubelens.main()
            return 0
        except SystemExit as exc:
            return exc.code if isinstance(exc.code, int) else (0 if exc.code is None else 1)

    e.run = run
    e.monkeypatch = monkeypatch
    e.ledger = lambda: {json.loads(l)["video_id"]: json.loads(l)
                        for l in (tmp_path / "state/ledger.jsonl").read_text().splitlines() if l.strip()}
    e.vid = lambda n: f"vid{n:08d}"[-11:].replace("_", "A")  # 11-char IDs: vid00000001
    return e


def write_csv(path: Path, ids, ts="2023-05-27T13:57:04+00:00", bom=False):
    path.parent.mkdir(parents=True, exist_ok=True)
    body = "Video ID,Playlist Video Creation Timestamp\n" + "".join(f"{i},{ts}\n" for i in ids)
    path.write_text(("﻿" if bom else "") + body, encoding="utf-8")
