import csv
import json
from pathlib import Path

from youtube_transcript_api._errors import IpBlocked, TranscriptsDisabled

import tubelens
from conftest import GOOD_REPLY, FakeTranscript, S3Error, write_csv


def keys(env):
    return sorted(env.s3.objects)


# ---------- unit: parsing helpers ----------

def test_parse_analysis_variants():
    p = tubelens.parse_analysis(GOOD_REPLY)
    assert p["name"] == "SleepScience" and p["category"] == "Health" and p["language"] == "en"
    assert p["summary"].startswith("THESIS:") and "NAME:" not in p["summary"] and not p["skip"]
    bold = "THESIS: t\n\n**NAME:** Deep Work Habits\n**CATEGORY:** news & politics\n**LANGUAGE:** EN"
    p = tubelens.parse_analysis(bold)
    assert p["name"] == "DeepWorkHabits" and p["category"] == "NewsAndPolitics" and p["language"] == "en"
    assert tubelens.parse_analysis("SKIP\nNAME: X\nCATEGORY: Health\nLANGUAGE: en")["skip"]
    assert tubelens.parse_analysis("THESIS: t") is None
    assert tubelens.parse_analysis("t\nNAME: X\nCATEGORY: Gardening\nLANGUAGE: en") is None
    assert tubelens.parse_analysis("t\nNAME: X\nCATEGORY: Uncategorized\nLANGUAGE: en")["category"] == "Uncategorized"


def test_iso_duration_and_429():
    assert tubelens._iso_duration("PT1H2M3S") == 3723
    assert tubelens._iso_duration("PT45S") == 45
    assert tubelens._iso_duration("P0D") == 0 and tubelens._iso_duration("") == 0
    assert tubelens._has_429("HTTP Error 429") and not tubelens._has_429("v=ab429cdefgh")


def test_rate_limiter_spaces_requests():
    import time
    rl = tubelens.RateLimiter(0.05, 0)
    t0 = time.monotonic()
    for _ in range(4):
        rl.wait()
    assert time.monotonic() - t0 >= 0.14


def test_metered_session_counts_bytes(monkeypatch):
    import http.server, threading
    class H(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200); self.send_header("Content-Length", "5000"); self.end_headers()
            self.wfile.write(b"x" * 5000)
        def log_message(self, *a): pass
    srv = http.server.HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    monkeypatch.setattr(tubelens, "STATE_DIR", Path("."))
    monkeypatch.setattr(tubelens, "PROXY_METER", tubelens.ProxyMeter(10))
    tubelens._METER_TLS.bytes = 0
    r = tubelens.MeteredSession().get(f"http://127.0.0.1:{srv.server_port}/")
    srv.shutdown()
    assert r.status_code == 200
    assert tubelens._METER_TLS.bytes >= 5000 + tubelens.TLS_OVERHEAD_BYTES
    assert tubelens.PROXY_METER.run_bytes == tubelens._METER_TLS.bytes


# ---------- input reading ----------

def test_read_inputs_directory_dedupe_and_playlist_metadata(tmp_path):
    d = tmp_path / "playlists"
    write_csv(d / "Imp-videos.csv", ["aaaaaaaaaaa", "bbbbbbbbbbb"], bom=True)
    write_csv(d / "Finance-videos.csv", ["bbbbbbbbbbb", "ccccccccccc"], ts="2024-01-01T00:00:00+00:00")
    (d / "playlists.csv").write_text(
        "Playlist ID,Add new videos to top,Playlist Title (Original),Playlist Visibility\n"
        "PL1,False,Imp,Private\nPL2,False,Finance,Unlisted\n", encoding="utf-8")
    jobs, bad = tubelens.read_inputs(str(d))
    assert list(jobs) == ["bbbbbbbbbbb", "ccccccccccc", "aaaaaaaaaaa"] or set(jobs) == {"aaaaaaaaaaa", "bbbbbbbbbbb", "ccccccccccc"}
    assert bad == []
    b = jobs["bbbbbbbbbbb"].playlists
    assert {p["name"] for p in b} == {"Imp", "Finance"}
    imp = next(p for p in b if p["name"] == "Imp")
    assert imp["id"] == "PL1" and imp["visibility"] == "Private" and imp["added_at"].startswith("2023-05-27")
    jobs, _ = tubelens.read_inputs(str(d), only="finance")
    assert set(jobs) == {"bbbbbbbbbbb", "ccccccccccc"}


def test_read_inputs_text_inline_and_refeed(tmp_path):
    f = tmp_path / "ids.txt"
    f.write_text("# my list\naaaaaaaaaaa, https://youtu.be/bbbbbbbbbbb\nhttps://www.youtube.com/shorts/ccccccccccc # short\nnot-an-id\n")
    jobs, bad = tubelens.read_inputs(str(f), default_playlist="Misc")
    assert set(jobs) == {"aaaaaaaaaaa", "bbbbbbbbbbb", "ccccccccccc"} and bad == ["not-an-id"]
    assert jobs["ccccccccccc"].is_short_hint and jobs["aaaaaaaaaaa"].playlists[0]["name"] == "Misc"
    jobs, _ = tubelens.read_inputs("aaaaaaaaaaa,bbbbbbbbbbb")
    assert set(jobs) == {"aaaaaaaaaaa", "bbbbbbbbbbb"}
    c = tmp_path / "failed.csv"
    c.write_text("Video ID,Playlists,Stage,Error\naaaaaaaaaaa,Imp|Finance,transcript,x\n")
    jobs, _ = tubelens.read_inputs(str(c))
    assert {p["name"] for p in jobs["aaaaaaaaaaa"].playlists} == {"Imp", "Finance"}
    assert tubelens.looks_like_batch("aaaaaaaaaaa,bbbbbbbbbbb") and not tubelens.looks_like_batch("aaaaaaaaaaa")
    assert not tubelens.looks_like_batch("https://www.youtube.com/@chan")


# ---------- end to end ----------

def test_happy_path_mirror_sidecar_r2_and_resume(env):
    d = env.tmp / "playlists"
    ids = [env.vid(i) for i in (1, 2, 3)]
    write_csv(d / "Imp-videos.csv", ids[:2])
    write_csv(d / "Fitness-videos.csv", ids[1:])
    assert env.run("--input", str(d), "--workers", "1") == 0

    key = "tubelens/Health/chanhandle/vid00000001_SleepScience.md"
    md = (env.tmp / "output" / key).read_text()
    assert md.startswith("---\nvideo_id: \"vid00000001\"") and "## Summary" in md and "## Transcript" in md
    meta = json.loads((env.tmp / "output" / key.replace(".md", ".meta.json")).read_text())
    assert meta["schema_version"] == 2 and meta["channel"] == "chanhandle" and meta["duration_seconds"] == 605
    assert meta["visibility"] == "private" and meta["prompt_version"].startswith("v2-")
    assert isinstance(meta["entities"], list) and isinstance(meta["frameworks"], list) and isinstance(meta["claims"], list)
    assert meta["transcript_truncated"] is False and meta["transcript_original_chars"] == meta["transcript_chars"]
    assert meta["previous_r2_keys"] == [] and set(meta["usage"]) == {
        "input_tokens", "output_tokens", "cache_read_tokens", "cache_creation_input_tokens", "est_cost_usd"
    }
    assert meta["topics"] == ["sleep", "health", "recovery"] and meta["thesis"] == "Sleep drives recovery."
    assert meta["transcript_kind"] == "manual" and meta["r2_key"] == key
    # local tree == R2 tree, byte for byte
    local = sorted(str(p.relative_to(env.tmp / "output")) for p in (env.tmp / "output").rglob("*") if p.is_file())
    assert local == keys(env) and len(local) == 6
    for k in keys(env):
        assert (env.tmp / "output" / k).read_bytes() == env.s3.objects[k]
    # video in two playlists -> one job, two memberships
    both = json.loads((env.tmp / "output/tubelens/Health/chanhandle/vid00000002_SleepScience.meta.json").read_text())
    assert {p["name"] for p in both["playlists"]} == {"Imp", "Fitness"}
    # run summary + index
    run_dir = next((env.tmp / "state/runs").iterdir())
    rows = list(csv.DictReader((run_dir / "summary.csv").open()))
    assert [r["status"] for r in rows] == ["done"] * 3 and all(r["uploaded"] == "True" for r in rows)
    assert len((env.tmp / "state/index.jsonl").read_text().splitlines()) == 3
    assert all(e["status"] == "done" and e["uploaded"] for e in env.ledger().values())

    # second run: everything skipped, nothing fetched or paid for
    yt_calls, llm_calls, puts = sum(env.yt.calls.values()), sum(env.llm.calls.values()), sum(env.s3.puts.values())
    assert env.run("--input", str(d)) == 0
    assert (sum(env.yt.calls.values()), sum(env.llm.calls.values()), sum(env.s3.puts.values())) == (yt_calls, llm_calls, puts)


def test_new_playlist_membership_updates_sidecar_without_reprocessing(env):
    vid = env.vid(1)
    write_csv(env.tmp / "p" / "A-videos.csv", [vid])
    assert env.run("--input", str(env.tmp / "p")) == 0
    write_csv(env.tmp / "p" / "B-videos.csv", [vid], ts="2025-02-02T00:00:00+00:00")
    calls = sum(env.yt.calls.values())
    assert env.run("--input", str(env.tmp / "p")) == 0
    assert sum(env.yt.calls.values()) == calls
    meta_key = "tubelens/Health/chanhandle/vid00000001_SleepScience.meta.json"
    for blob in (json.loads(env.s3.objects[meta_key]), json.loads((env.tmp / "output" / meta_key).read_text())):
        assert {p["name"] for p in blob["playlists"]} == {"A", "B"}
    assert {p["name"] for p in env.ledger()[vid]["playlists"]} == {"A", "B"}


def test_max_new_paces_across_runs_and_dry_run(env, capsys):
    ids = [env.vid(i) for i in range(1, 6)]
    write_csv(env.tmp / "p" / "L-videos.csv", ids)
    assert env.run("--input", str(env.tmp / "p"), "--dry-run") == 0
    assert not (env.tmp / "state").exists() and not (env.tmp / "output").exists()
    assert "nothing was fetched" in capsys.readouterr().out
    for expected in (2, 4, 5):
        assert env.run("--input", str(env.tmp / "p"), "--max-new", "2", "--workers", "1") == 0
        assert sum(1 for e in env.ledger().values() if e["status"] == "done") == expected


def test_permanent_failures_are_deferred_with_caption_tracks(env):
    a, b, c, d, e_ = (env.vid(i) for i in range(1, 6))
    env.missing.add(a)                                                     # private/deleted -> API omits it
    env.yt.scripts[b] = [TranscriptsDisabled(b)]
    env.yt.scripts[c] = [[FakeTranscript("hi", True), FakeTranscript("te", False)]]  # no English track
    env.yt.scripts[d] = [[FakeTranscript("en", False, "tiny")]]            # < 400 chars
    env.llm.analysis = lambda title, n: "SKIP\nNAME: Music\nCATEGORY: Entertainment\nLANGUAGE: en" if title.endswith(e_) else GOOD_REPLY
    write_csv(env.tmp / "p" / "Mix-videos.csv", [a, b, c, d, e_, env.vid(6)])
    code = env.run("--input", str(env.tmp / "p"))
    assert code == 0                                                       # deferrals are not failures
    led = env.ledger()
    assert {k: (v["status"], v["reason"]) for k, v in led.items()} == {
        a: ("deferred", "unavailable"), b: ("deferred", "no_captions"), c: ("deferred", "no_english_track"),
        d: ("deferred", "too_short"), e_: ("deferred", "model_skip"), env.vid(6): ("done", "")}
    rows = {r["Video ID"]: r for r in csv.DictReader((env.tmp / "state/deferred.csv").open())}
    assert set(rows) == {a, b, c, d, e_}
    assert rows[c]["Available Captions"] == "hi(auto), te(manual)" and rows[c]["Playlists"] == "Mix"
    assert len(keys(env)) == 2                                             # only the good video was published
    # re-running does not touch them again; --retry-deferred does (and bypasses the cached permanent error)
    before = sum(env.yt.calls.values())
    assert env.run("--input", str(env.tmp / "p")) == 0 and sum(env.yt.calls.values()) == before
    env.missing.clear()
    env.yt.scripts[b] = [[FakeTranscript("en", True)]]
    assert env.run("--input", str(env.tmp / "state/deferred.csv"), "--retry-deferred") == 0
    assert env.ledger()[b]["status"] == "done"
    assert b not in {r["Video ID"] for r in csv.DictReader((env.tmp / "state/deferred.csv").open())}


def test_transient_errors_retry_then_succeed(env):
    v = env.vid(1)
    env.yt.scripts[v] = [IpBlocked(v), IpBlocked(v), [FakeTranscript("en", True)]]
    write_csv(env.tmp / "p" / "L-videos.csv", [v])
    assert env.run("--input", str(env.tmp / "p"), "--workers", "1") == 0
    rec = env.ledger()[v]
    assert rec["status"] == "done" and rec["retries"] == 2 and env.yt.calls[v] == 3
    meta = json.loads(next((env.tmp / "output").rglob("*.meta.json")).read_text())
    assert meta["transcript_kind"] == "auto"


def test_exhausted_retries_fail_then_park_then_retry_failed(env, capsys):
    v, ok = env.vid(1), env.vid(2)
    env.yt.scripts[v] = [IpBlocked(v)]
    write_csv(env.tmp / "p" / "L-videos.csv", [v, ok])
    assert env.run("--input", str(env.tmp / "p"), "--workers", "1", "--max-attempts", "2") == 1
    rec = env.ledger()[v]
    assert rec["status"] == "failed" and rec["stage"] == "transcript" and rec["error_kind"] == "transient"
    assert env.yt.calls[v] == 4          # 2 attempts in the main pass + 2 in the retry round
    assert env.ledger()[ok]["status"] == "done"
    run_dir = sorted((env.tmp / "state/runs").iterdir())[-1]
    assert [r["Video ID"] for r in csv.DictReader((run_dir / "failed.csv").open())] == [v]
    assert rec["fail_runs"] == 1
    for n in (2, 3):                      # runs 2 and 3 fail again
        env.run("--input", str(env.tmp / "p"), "--workers", "1", "--max-attempts", "1", "--retry-rounds", "0")
        assert env.ledger()[v]["fail_runs"] == n
    calls = env.yt.calls[v]               # now parked: the next plain run leaves it alone
    capsys.readouterr()
    assert env.run("--input", str(env.tmp / "p")) == 0
    assert env.yt.calls[v] == calls and "parked" in capsys.readouterr().out
    env.yt.scripts[v] = [[FakeTranscript("en", False)]]
    assert env.run("--retry-failed", "--workers", "1") == 0   # no input needed: comes from the ledger
    assert env.ledger()[v]["status"] == "done" and env.ledger()[v]["fail_runs"] == 0


def test_circuit_breaker_aborts_run_and_leaves_rest_pending(env, monkeypatch):
    orig = tubelens.CircuitBreaker
    monkeypatch.setattr(tubelens, "CircuitBreaker", lambda: orig(threshold=3, cooldown=0.01, max_trips=1))
    ids = [env.vid(i) for i in range(1, 13)]
    for i in ids:
        env.yt.scripts[i] = [IpBlocked(i)]
    write_csv(env.tmp / "p" / "L-videos.csv", ids)
    code = env.run("--input", str(env.tmp / "p"), "--workers", "1", "--max-attempts", "1", "--retry-rounds", "0")
    assert code == 2
    summary = json.loads(next((env.tmp / "state/runs").iterdir()).joinpath("summary.json").read_text())
    assert summary["stopped_reason"] == "blocked" and summary["counts"]["not_run"] > 0
    assert len(env.ledger()) < len(ids)   # never-started videos are not recorded as failed


def test_proxy_budget_stops_run_cleanly_and_persists_usage(env, monkeypatch):
    monkeypatch.setenv("WEBSHARE_PROXY_USERNAME", "u")
    monkeypatch.setenv("WEBSHARE_PROXY_PASSWORD", "p")

    class Metered:
        calls = 0
        def list(self, vid):
            tubelens.PROXY_METER.add(700_000)
            tubelens._METER_TLS.bytes += 700_000
            return env.yt.list(vid)
    monkeypatch.setattr(tubelens, "_get_transcript_api", lambda direct=False: Metered())
    ids = [env.vid(i) for i in range(1, 6)]
    write_csv(env.tmp / "p" / "L-videos.csv", ids)
    code = env.run("--input", str(env.tmp / "p"), "--workers", "1", "--proxy-budget-mb", "1")
    assert code == 2
    done = [v for v, e in env.ledger().items() if e["status"] == "done"]
    assert 1 <= len(done) < 5
    usage = json.loads((env.tmp / "state/proxy_usage.json").read_text())
    assert list(usage.values())[0] >= 1_048_576
    summary = json.loads(next((env.tmp / "state/runs").iterdir()).joinpath("summary.json").read_text())
    assert summary["stopped_reason"] == "proxy_budget" and summary["proxy_estimate"]["run_bytes"] >= 700_000
    # next run in the same month starts out of budget and stops before any request
    before = sum(env.yt.calls.values())
    assert env.run("--input", str(env.tmp / "p"), "--workers", "1", "--proxy-budget-mb", "1") == 2
    assert sum(env.yt.calls.values()) == before


def test_proxy_mode_fallback_goes_direct_first(env, monkeypatch):
    monkeypatch.setenv("WEBSHARE_PROXY_USERNAME", "u")
    monkeypatch.setenv("WEBSHARE_PROXY_PASSWORD", "p")
    used = []
    v = env.vid(1)
    env.yt.scripts[v] = [IpBlocked(v), [FakeTranscript("en", False)]]
    monkeypatch.setattr(tubelens, "_get_transcript_api", lambda direct=False: (used.append(direct), env.yt)[1])
    write_csv(env.tmp / "p" / "L-videos.csv", [v])
    assert env.run("--input", str(env.tmp / "p"), "--proxy-mode", "fallback") == 0
    assert used == [True, False]          # attempt 1 direct, attempt 2 proxied


def test_upload_retry_and_fatal_credentials(env):
    v = env.vid(1)
    write_csv(env.tmp / "p" / "L-videos.csv", [v])
    env.s3.failures = [ConnectionError("reset"), None]        # first put fails, then works
    assert env.run("--input", str(env.tmp / "p"), "--workers", "1") == 0
    assert env.ledger()[v]["status"] == "done" and env.ledger()[v]["retries"] == 1
    assert len(keys(env)) == 2

    w = env.vid(2)
    write_csv(env.tmp / "p" / "M-videos.csv", [w])
    env.s3.failures = [S3Error("AccessDenied")]
    assert env.run("--input", str(env.tmp / "p"), "--workers", "1") == 2
    assert w not in env.ledger()                              # aborted, not marked failed
    assert (env.tmp / "output/tubelens/Health/chanhandle/vid00000002_SleepScience.md").exists()  # local copy kept


def test_etag_mismatch_is_a_transient_failure(env):
    class Bad:
        def put_object(self, **kw):
            return {"ETag": '"' + "0" * 32 + '"'}
    env.monkeypatch.setattr(tubelens, "_r2_client", lambda cfg: Bad())
    write_csv(env.tmp / "p" / "L-videos.csv", [env.vid(1)])
    assert env.run("--input", str(env.tmp / "p"), "--max-attempts", "1", "--retry-rounds", "0") == 1
    assert "ETag mismatch" in env.ledger()[env.vid(1)]["error"]


def test_llm_bad_format_retries_and_auth_aborts(env):
    v = env.vid(1)
    env.llm.analysis = lambda title, n: "THESIS: only a summary, no trailer" if n == 1 else GOOD_REPLY
    write_csv(env.tmp / "p" / "L-videos.csv", [v])
    assert env.run("--input", str(env.tmp / "p")) == 0
    assert env.ledger()[v]["retries"] == 1

    class AuthenticationError(Exception):
        pass
    env.llm.fail = AuthenticationError("bad key")
    write_csv(env.tmp / "p" / "M-videos.csv", [env.vid(2)])
    assert env.run("--input", str(env.tmp / "p")) == 2
    assert env.vid(2) not in env.ledger()


def test_local_only_mode_without_r2(env, monkeypatch):
    monkeypatch.delenv("R2_BUCKET")
    write_csv(env.tmp / "p" / "L-videos.csv", [env.vid(1)])
    assert env.run("--input", str(env.tmp / "p")) == 0
    assert env.s3.puts == {} and not env.ledger()[env.vid(1)]["uploaded"]
    assert (env.tmp / "output/tubelens/Health/chanhandle/vid00000001_SleepScience.md").exists()


def test_without_api_key_falls_back_to_ytdlp(env, monkeypatch):
    monkeypatch.delenv("YOUTUBE_API_KEY")
    monkeypatch.setattr(tubelens, "_ytdlp_metadata", lambda vid, proxy="": tubelens.Video(
        video_id=vid, title=f"Title {vid}", upload_date="20240101", duration=300, is_short=False,
        channel="ytdlphandle", channel_id="UCx"))
    write_csv(env.tmp / "p" / "L-videos.csv", [env.vid(1)])
    assert env.run("--input", str(env.tmp / "p")) == 0
    assert (env.tmp / "output/tubelens/Health/ytdlphandle/vid00000001_SleepScience.md").exists()


def test_legacy_name_cache_keeps_r2_key_stable(env):
    cache = env.tmp / ".channel_cache/_videos"
    cache.mkdir(parents=True)
    (cache / f"{env.vid(1)}.name.json").write_text(json.dumps({"name": "OldName"}))
    (cache / f"{env.vid(1)}.category.json").write_text(json.dumps({"category": "Science"}))
    write_csv(env.tmp / "p" / "L-videos.csv", [env.vid(1)])
    assert env.run("--input", str(env.tmp / "p")) == 0
    assert keys(env)[0] == "tubelens/Science/chanhandle/vid00000001_OldName.md"


def test_single_video_mode_is_detailed_and_always_reprocessed(env, tmp_path):
    v = env.vid(1)
    out = tmp_path / "copy.md"
    assert env.run(v, "--output", str(out)) == 0
    md = out.read_text()
    assert "Detailed summary text." in md and "THESIS:" in md
    meta = json.loads(next((env.tmp / "output").rglob("*.meta.json")).read_text())
    assert meta["models"]["detailed"] == tubelens.REDUCE_MODEL_CHEAP
    calls = sum(env.yt.calls.values())
    assert env.run(v) == 0 and sum(env.yt.calls.values()) == calls   # cached transcript, but re-run happens
    assert env.s3.puts["tubelens/Health/chanhandle/vid00000001_SleepScience.md"] == 2


def test_batch_detailed_flag(env):
    write_csv(env.tmp / "p" / "L-videos.csv", [env.vid(1)])
    assert env.run("--input", str(env.tmp / "p"), "--detailed") == 0
    assert "Detailed summary text." in next((env.tmp / "output").rglob("*.md")).read_text()


def test_cached_permanent_error_not_refetched(env):
    v = env.vid(1)
    cache = env.tmp / ".channel_cache/_videos"
    cache.mkdir(parents=True)
    (cache / f"{v}.json").write_text(json.dumps({"video_id": v, "transcript": "", "error": "TranscriptsDisabled"}))
    write_csv(env.tmp / "p" / "L-videos.csv", [v])
    assert env.run("--input", str(env.tmp / "p")) == 0
    assert env.ledger()[v]["reason"] == "no_captions" and env.yt.calls[v] == 0


def test_inline_list_and_bad_tokens(env, capsys):
    assert env.run(f"{env.vid(1)},{env.vid(2)},nonsense") == 0
    assert len(env.ledger()) == 2 and "unrecognised" in capsys.readouterr().out


def test_ledger_survives_torn_last_line_and_compacts(tmp_path):
    p = tmp_path / "ledger.jsonl"
    p.write_text(json.dumps({"video_id": "a", "status": "done"}) + "\n" + '{"video_id": "b", "sta')
    led = tubelens.Ledger(tmp_path)
    assert set(led.entries) == {"a"}


# ---------- regression: channel mode still works and now mirrors locally ----------

def test_channel_mode_still_works_and_mirrors(env, monkeypatch):
    vids = [tubelens.Video(video_id=env.vid(i), title=f"T{i}", upload_date=f"2025010{i}", duration=600, is_short=False)
            for i in (1, 2)]
    monkeypatch.setattr(tubelens, "list_channel_videos", lambda url, skip_shorts=False: vids)
    monkeypatch.setattr(tubelens, "CHANNEL_ID", "UCchan123")
    assert env.run("https://www.youtube.com/@somechannel", "--limit", "5") == 0
    assert (env.tmp / "somechannel_top2_result.md").exists()
    assert (env.tmp / "output/tubelens/Health/somechannel/UCchan123_SleepScience.md").exists()
    assert "tubelens/Health/somechannel/UCchan123_SleepScience.md" in keys(env)


# ---------- Data API client + library wiring ----------

def test_data_api_chunks_of_50_and_handle_cache(tmp_path, monkeypatch):
    monkeypatch.setattr(tubelens, "STATE_DIR", tmp_path)
    urls = []

    def fake_get(url, timeout=20):
        urls.append(url)
        if "/channels?" in url:
            return {"items": [{"id": "UC1", "snippet": {"customUrl": "@handle1"}}]}
        ids = url.split("id=")[1].split("&")[0].split("%2C")
        return {"items": [{"id": i, "snippet": {"title": "t", "channelId": "UC1", "channelTitle": "C",
                                                "publishedAt": "2024-03-04T00:00:00Z"},
                           "contentDetails": {"duration": "PT59S"}} for i in ids[:-1]]}  # last id of each chunk "missing"

    monkeypatch.setattr(tubelens, "_api_get", fake_get)
    ids = [f"id{n:09d}" for n in range(120)]
    videos, missing = tubelens.prefetch_metadata(ids, "KEY")
    assert sum("/videos?" in u for u in urls) == 3 and len(missing) == 3 and len(videos) == 117
    v = videos[ids[0]]
    assert v.channel == "handle1" and v.is_short and v.upload_date == "20240304" and v.duration == 59
    n_channel_calls = sum("/channels?" in u for u in urls)
    tubelens.api_channel_handles(["UC1"], "KEY")        # cached on disk: no new call
    assert sum("/channels?" in u for u in urls) == n_channel_calls == 1


def test_data_api_failure_falls_back_instead_of_raising(monkeypatch):
    def boom(url, timeout=20):
        raise RuntimeError("HTTP 403 quotaExceeded")
    monkeypatch.setattr(tubelens, "_api_get", boom)
    assert tubelens.prefetch_metadata(["aaaaaaaaaaa"], "KEY") == ({}, set())


def test_api_get_error_never_leaks_the_key(monkeypatch):
    import urllib.error
    def raise_403(url, timeout=0):
        raise urllib.error.HTTPError(url, 403, "Forbidden", {}, None)
    monkeypatch.setattr(tubelens.urllib.request, "urlopen", raise_403)
    try:
        tubelens._api_get("https://www.googleapis.com/youtube/v3/videos?key=SECRETKEY")
    except RuntimeError as e:
        assert "SECRETKEY" not in str(e) and "403" in str(e)


def test_transcript_api_uses_metered_proxied_session(monkeypatch):
    monkeypatch.setenv("WEBSHARE_PROXY_USERNAME", "u")
    monkeypatch.setenv("WEBSHARE_PROXY_PASSWORD", "p")
    tubelens._NOTICES_SHOWN.clear()
    import threading
    out = {}
    def worker():
        out["proxied"] = tubelens._get_transcript_api()
        out["direct"] = tubelens._get_transcript_api(direct=True)
        out["again"] = tubelens._get_transcript_api()
    t = threading.Thread(target=worker); t.start(); t.join()
    client = out["proxied"]._fetcher._http_client
    assert isinstance(client, tubelens.MeteredSession) and "p.webshare.io" in client.proxies["https"]
    assert client.headers.get("Connection") == "close"           # new IP per request
    assert not isinstance(out["direct"]._fetcher._http_client, tubelens.MeteredSession)
    assert out["proxied"] is out["again"]
    assert tubelens._get_transcript_api() is not out["proxied"]   # per-thread instances (library isn't thread-safe)
    assert tubelens._ytdlp_proxy_url().startswith("http://u-rotate:p@p.webshare.io")


def test_cli_usage_errors(env):
    assert env.run("--input", "no/such/path.csv") == 1   # clear "not an existing file" exit
    assert env.run() == 2                                # argparse: nothing to do


def test_real_transcript_list_objects_classify_correctly(env, monkeypatch):
    """Same checks as the fakes, but with the library's real TranscriptList/Transcript classes."""
    import requests
    from youtube_transcript_api._transcripts import TranscriptList
    caps = {"captionTracks": [
        {"baseUrl": "http://x/a", "name": {"runs": [{"text": "Hindi (auto-generated)"}]}, "languageCode": "hi", "kind": "asr",
         "isTranslatable": True},
        {"baseUrl": "http://x/b", "name": {"runs": [{"text": "Telugu"}]}, "languageCode": "te"}],
        "translationLanguages": [{"languageName": {"runs": [{"text": "English"}]}, "languageCode": "en"}]}
    tl = TranscriptList.build(requests.Session(), "vid00000001", caps)
    tracks = tubelens._track_summary(tl)
    assert {(t["language_code"], t["is_generated"], t["is_translatable"]) for t in tracks} == {
        ("hi", True, True), ("te", False, False)}

    class Api:
        def list(self, vid):
            return tl
    monkeypatch.setattr(tubelens, "_get_transcript_api", lambda direct=False: Api())
    write_csv(env.tmp / "p" / "L-videos.csv", ["vid00000001"])
    assert env.run("--input", str(env.tmp / "p")) == 0
    rec = env.ledger()["vid00000001"]
    assert rec["reason"] == "no_english_track" and [t["language_code"] for t in rec["detail"]["tracks"]] == ["te", "hi"]


# ---------- regression tests for bug fixes ----------

def test_r2_fatal_codes_abort_on_auth_and_account_errors(monkeypatch):
    for code in ("Unauthorized", "ExpiredToken", "InvalidToken", "AccountProblem"):
        assert code in tubelens._R2_FATAL_CODES

        class FailingS3:
            def put_object(self, **kw):
                raise S3Error(code)

        monkeypatch.setattr(tubelens, "_r2_client", lambda cfg, _s=FailingS3(): _s)
        try:
            tubelens.r2_put({"BUCKET": "bkt"}, "k.md", b"hi", "text/markdown")
        except tubelens.RunAbort as exc:
            assert exc.reason == "r2_auth" and code in str(exc)
        else:
            raise AssertionError(f"Expected RunAbort for R2 error code {code}")


def test_extract_topics_inline_and_multiline_bullets():
    assert tubelens._extract_topics("TOPICS: sleep, health, recovery") == ["sleep", "health", "recovery"]
    assert tubelens._extract_topics("**TOPICS:** #sleep; health | recovery") == ["sleep", "health", "recovery"]

    real_failure = (
        "THESIS: Viral food trends reshape global commodity markets.\n"
        "CLAIMS:\n"
        "- Pistachio prices spiked.\n"
        "MODELS: Supply shocks\n"
        "TOPICS:\n"
        "- Viral food trends\n"
        "- Cocoa and pistachio supply\n"
    )
    assert tubelens._extract_topics(real_failure) == ["Viral food trends", "Cocoa and pistachio supply"]

    bold_bullets = (
        "THESIS: t\n"
        "**TOPICS:**\n"
        "* **Topic One**\n"
        "• Topic Two, with comma\n"
        "1. Topic Three\n"
        "MODELS: stops before next header\n"
    )
    assert tubelens._extract_topics(bold_bullets) == ["Topic One", "Topic Two, with comma", "Topic Three"]
    assert tubelens._extract_topics("THESIS: no topics here") == []


def test_ytdlp_metadata_published_at_and_short_threshold(monkeypatch):
    class FakeYDL:
        def __init__(self, opts):
            self.opts = opts

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def extract_info(self, url, download=False):
            return fake_info

    monkeypatch.setattr(tubelens.yt_dlp, "YoutubeDL", FakeYDL)

    # Fallback ISO-8601 published_at from upload_date; 120s is now a Short (<= 180s)
    fake_info = {"title": "Short 120s", "upload_date": "20240304", "duration": 120, "uploader_id": "@chan"}
    v = tubelens._ytdlp_metadata("vid00000001")
    assert v.published_at == "2024-03-04T00:00:00Z" and v.is_short is True and v.channel == "chan"

    # Boundary: 180s -> Short, 181s -> not Short
    fake_info = {"title": "Exact 180", "upload_date": "20240304", "duration": 180}
    assert tubelens._ytdlp_metadata("vid00000002").is_short is True
    fake_info = {"title": "Over 180", "upload_date": "20240304", "duration": 181}
    assert tubelens._ytdlp_metadata("vid00000003").is_short is False

    # Prefers Unix timestamp when present
    fake_info = {"title": "With TS", "upload_date": "20240304", "timestamp": 1709521445, "duration": 600}
    v = tubelens._ytdlp_metadata("vid00000004")
    assert v.published_at == "2024-03-04T03:04:05Z" and v.is_short is False

    # Invalid/missing upload_date without timestamp -> ""
    fake_info = {"title": "No Date", "upload_date": "bad", "duration": 0}
    assert tubelens._ytdlp_metadata("vid00000005").published_at == ""

    # /shorts/ URL hint still forces is_short=True even for duration > 180s
    fake_info = {"title": "Long Hint", "upload_date": "20240304", "duration": 240}
    ctx = tubelens.RunCtx(
        run_id="r", client=None, limiter=tubelens.RateLimiter(0, 0), breaker=tubelens.CircuitBreaker(),
        ledger=None, max_attempts=1, detailed=False, detailed_model="", meta={}, api_missing=set(),
        ytdlp_proxy="", refresh_errors=False, r2=None,
    )
    v = tubelens.stage_meta(ctx, tubelens.Job("vid00000006", is_short_hint=True), tubelens.JobResult("vid00000006"))
    assert v.is_short is True and v.published_at == "2024-03-04T00:00:00Z"


def test_csv_formula_injection_sanitized_and_id_round_trips(tmp_path, monkeypatch):
    for prefix in ("=", "+", "-", "@", "\t", "\r"):
        assert tubelens._csv_safe(f"{prefix}payload") == f"'{prefix}payload"
    assert tubelens._csv_safe("plain text") == "plain text"
    assert tubelens._csv_safe(42) == 42

    monkeypatch.setattr(tubelens, "STATE_DIR", tmp_path)
    led = tubelens.Ledger(tmp_path)
    led.record("-abc1234567", {
        "status": "deferred", "reason": "no_captions", "title": "=HYPERLINK(\"http://evil\")",
        "channel": "@chan", "duration": 30, "error": "+err", "playlists": [{"name": "\tPL"}],
        "run_id": "r1", "url": "\rhttps://example.com",
    })
    assert tubelens.write_deferred_files(led) == 1
    d_rows = list(csv.DictReader((tmp_path / "deferred.csv").open(newline="", encoding="utf-8")))
    assert d_rows[0]["Video ID"] == "'-abc1234567"
    assert d_rows[0]["Title"] == "'=HYPERLINK(\"http://evil\")"
    assert d_rows[0]["Channel"] == "'@chan"
    assert d_rows[0]["Error"] == "'+err"
    assert d_rows[0]["Playlists"] == "'\tPL"
    assert d_rows[0]["URL"] == "'\rhttps://example.com"

    run_dir = tmp_path / "runs" / "r1"
    results = [tubelens.JobResult(
        video_id="-abc1234567", status="failed", stage="transcript", reason="x",
        title="=1+1", channel="-ch", error="@boom", playlists=[{"name": "+PL"}], url="https://youtu.be/-abc1234567",
    )]
    tubelens.write_run_artifacts(run_dir, {"run_id": "r1"}, results)
    s_rows = list(csv.DictReader((run_dir / "summary.csv").open(newline="", encoding="utf-8")))
    f_rows = list(csv.DictReader((run_dir / "failed.csv").open(newline="", encoding="utf-8")))
    assert s_rows[0]["video_id"] == "'-abc1234567" and s_rows[0]["title"] == "'=1+1"
    assert s_rows[0]["channel"] == "'-ch" and s_rows[0]["playlists"] == "'+PL" and s_rows[0]["error"] == "'@boom"
    assert f_rows[0]["Video ID"] == "'-abc1234567" and f_rows[0]["Playlists"] == "'+PL" and f_rows[0]["Error"] == "'@boom"

    # Re-feeding sanitized failed.csv recovers the original leading-dash video ID
    jobs, bad = tubelens.read_inputs(str(run_dir / "failed.csv"))
    assert list(jobs) == ["-abc1234567"] and bad == []
