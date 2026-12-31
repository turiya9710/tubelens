# tubelens

<p align="center">
  <img src="./assets/tubelens_hero_header.png" alt="tubelens hero banner" width="700">
</p>

> **Stop Watching YouTube. Start Querying It.**

Absorb an entire YouTube channel — every video and short — in minutes, without watching a single second.

`tubelens` pulls transcripts from a whole channel, summarizes each video with a cheap model, then synthesizes everything into a thematic overview using a smart model. The result is a structured document that tells you what the creator actually argues, what frameworks they use, where they contradict themselves, and how their views have evolved over time.

```
$ python tubelens.py "https://www.youtube.com/@hubermanlab" --limit 50
[list] found 50 videos total
transcripts: 100%|████████████| 50/50 [00:42<00:00]
summaries:   100%|████████████| 48/48 [03:17<00:00]
[reduce] synthesizing chunk 1/1 with claude-sonnet-5-5
[done] wrote hubermanlab_top50_result.md
```

It also processes **lists of videos** — a Google Takeout playlist folder, a CSV/text file, or an inline list — one throttled, retried, resumable job per video, writing a Markdown file plus a metadata sidecar into a folder tree that mirrors your Cloudflare R2 bucket (see [Batch mode](#batch-mode--playlists-lists-files)).

> **New session / new contributor?** Read [Project context](#project-context-decisions-deferred-work-pending-tasks) at the bottom: it records every design decision, what was deliberately deferred, and what is still to do.

---

## Quick Start

For people who just want to run it.

### 1. Install

```bash
git clone https://github.com/turiya9710/tubelens.git
cd tubelens
```

Requires Python 3.10+. Create a virtual environment so `tubelens` dependencies stay isolated from your system Python:

```bash
python3 -m venv .venv
```

Activate it — **the command depends on your shell**:

```bash
source .venv/bin/activate          # bash / zsh (macOS/Linux default)
source .venv/bin/activate.csh      # tcsh / csh
source .venv/bin/activate.fish     # fish
.venv\Scripts\activate.bat         # Windows cmd
.venv\Scripts\Activate.ps1         # Windows PowerShell
```

> If you see `Badly placed ()'s.` you're in tcsh/csh — use the `.csh` variant above. The default `activate` script is bash-syntax and can't be sourced by csh-family shells.

Install dependencies:

```bash
pip install -r requirements.txt
```

When you're done with a session, `deactivate` exits the venv. Re-activate with the same command above next time.

### 2. Set your API key

`tubelens` reads `ANTHROPIC_API_KEY` from a `.env` file in the project root. **Don't paste the key into your shell history or commit it to git.**

Create `.env`:

```bash
cp .env.example .env
```

Open `.env` in your editor and paste your key:

```
ANTHROPIC_API_KEY=sk-ant-...
```

Get one at [console.anthropic.com](https://console.anthropic.com). You'll need credits — see [Cost](#cost-breakdown) below.

`.env` is already listed in `.gitignore`, so it won't be committed. Verify with `git status` before your first push.

> **Why `.env` and not `export`?**
> An `export` command lives in your shell history (`~/.bash_history`, `~/.zsh_history`) in plain text. A `.env` file stays out of version control and out of shell history. For team or CI use, swap `.env` for your platform's secret manager (GitHub Actions secrets, AWS Secrets Manager, Azure Key Vault, etc.).

**Optional — proxies.** YouTube blocks transcript requests from cloud-provider IPs and rate-limits heavy use from home IPs. If you hit `IpBlocked` or HTTP 429 errors, add Webshare rotating-residential credentials to `.env` (both are required; needs `youtube-transcript-api` v1.0+):

```
WEBSHARE_PROXY_USERNAME=...
WEBSHARE_PROXY_PASSWORD=...
```

Real environment variables override `.env`.

**Optional — YouTube Data API key (recommended for batch mode).** Metadata (title, channel, date, duration) for up to 50 videos per request, free, no scraping, no proxy bandwidth. Create a key in Google Cloud Console (enable *YouTube Data API v3*) and add:

```
YOUTUBE_API_KEY=...
```

Default quota is 10,000 units/day; one call (50 videos) costs 1 unit, so a 5,000-video backlog needs ~100 units. Without the key, tubelens falls back to yt-dlp per video, direct from your IP.

> **Keep personal data out of git.** `output/` (transcripts, summaries), `state/` (ledger, playlist memberships) and `.channel_cache/` contain your viewing history. Add them to `.gitignore`:
> ```
> .env
> output/
> state/
> .channel_cache/
> ```

To upload results to Cloudflare R2, see [Cloudflare R2 upload](#cloudflare-r2-upload-optional).

### 3. Run

```bash
python tubelens.py "https://www.youtube.com/@channelname"
```

Output lands in `<channelhandle>_top<N>_result.md` (e.g. `chamath_top4_result.md`, `hubermanlab_top20_result.md`). Running with `--limit 0` produces `<handle>_all_result.md`. Open in any markdown viewer. The same file is also copied into the local mirror `output/<R2_FOLDER>/<Category>/<channel>/<ChannelId>_<Name>.md` (see [R2 upload](#cloudflare-r2-upload-optional)). A `<result>.manifest.json` sidecar is written next to it; re-runs use it to skip the Claude call when the videos and reduce model are unchanged.

**Default behavior:** processes up to 20 most recent videos, skips shorts, uses Claude Sonnet 5.5 for the synthesis. These defaults are tuned for fast, cheap first runs — under $0.10 for most channels. Override anything below.

### Common flags

```bash
--limit 0              # process the whole channel (default: 20 most recent)
--include-shorts       # include /shorts (default: skipped)
--output custom.md     # custom output filename (default: <handle>_top<N>_result.md or <handle>_all_result.md)
--reduce-model opus    # use Opus 5.5 for highest-quality synthesis (default: sonnet, ~5x cheaper)
--transcript-workers 2 # parallel transcript fetches (default: 8); lower if YouTube rate-limits you
```

### Single video

Pass a video URL (`watch?v=`, `youtu.be/`, `/shorts/`, `/embed/`, `/live/`) or a bare 11-character video ID instead of a channel URL. A single video is a batch of one: it always re-runs (cheap — transcript and analysis are cached) and uses the same pipeline as [batch mode](#batch-mode--playlists-lists-files):

```bash
python tubelens.py "https://www.youtube.com/watch?v=dQw4w9WgXcQ"
python tubelens.py dQw4w9WgXcQ
python tubelens.py dQw4w9WgXcQ --no-detailed      # skip the Sonnet detailed summary
python tubelens.py dQw4w9WgXcQ --output here.md   # also copy the report to ./here.md
```

The report is written to `output/<R2_FOLDER>/<Category>/<channel>/<VideoID>_<Name>.md` (with a `.meta.json` next to it) and uploaded to R2 if configured. It contains YAML front matter, metadata (title, URL, type, duration, uploaded date, `GeneratedDate`), a structured summary (Haiku), a detailed summary (the `--reduce-model` model; on by default for a single video, off for batch) and the full transcript. Transcripts under 400 characters are not summarized (the video is *deferred*, see below). Cached in `.channel_cache/_videos/`.

### Batch mode — playlists, lists, files

Give tubelens a Google Takeout playlist folder, one playlist CSV, a text file, or an inline list. Each video goes through the same pipeline — **metadata → transcript → one Haiku call → local file + sidecar → R2 upload** — with a global throttle, retries, and a ledger so runs are resumable.

```bash
python tubelens.py --input playlists/ --max-new 50              # 50 new videos today; run again tomorrow
python tubelens.py --input playlists/ --only-playlists Imp,Finance
python tubelens.py --input playlists/Imp-videos.csv
python tubelens.py --input ids.txt                              # IDs/URLs, one per line or comma-separated, # comments ok
python tubelens.py "dQw4w9WgXcQ,https://youtu.be/abc123XYZ_-"   # inline list
python tubelens.py --input playlists/ --dry-run                 # show the plan, touch nothing
python tubelens.py --retry-failed                               # re-run failures recorded in state/
python tubelens.py --input state/deferred.csv --retry-deferred  # revisit deferred videos later
```

**Input.** A directory is scanned for `*-videos.csv` (Takeout format: `Video ID,Playlist Video Creation Timestamp`). The playlist name is the filename minus `-videos.csv`; `playlists.csv` in the same folder (or `--playlists-csv`) supplies the playlist ID and visibility. A video in several playlists (e.g. *Imp* and *Watch later*) is **processed once** and keeps every membership: playlists are metadata, not folders. If a finished video later shows up in another playlist, its sidecar (local and R2) is updated in place without re-processing.

**Pacing and politeness.**
- All YouTube requests (metadata fallback + transcripts) share one rate limiter: `--delay 1.0` s plus `--jitter 0.5` s random, across all workers. Claude calls and uploads run in parallel outside the limiter (`--workers 4`).
- With the Webshare *rotating residential* endpoint every request exits from a different IP, so "a different proxy per job" is automatic. Bandwidth is metered and budgeted, see [Proxy & bandwidth](#proxy--bandwidth-budget).
- `--max-new N` caps how many unfinished videos a run touches. Re-run the same command tomorrow: finished videos are skipped, so the backlog drains N per run.

| Flag | Default | Meaning |
| ---- | ------- | ------- |
| `--input PATH` | — | directory / CSV / text file of video IDs (or pass a comma-separated list as the positional arg) |
| `--only-playlists A,B` | all | only read these playlists |
| `--playlist-name NAME` | — | tag a plain list/file with a playlist name |
| `--max-new N` | 0 (no cap) | videos to process this run |
| `--delay` / `--jitter` | 1.0 / 0.5 | seconds between YouTube requests (+ random) |
| `--workers` | 4 | parallel jobs |
| `--max-attempts` | 3 | tries per stage for transient errors |
| `--retry-rounds` / `--retry-cooldown` | 1 / 60 | extra end-of-run passes over transient failures |
| `--proxy-mode` | always | `always` via Webshare · `fallback` direct first, proxy on retry · `never` |
| `--proxy-budget-mb` | 900 | stop cleanly when estimated proxy use this month reaches N MB (0 = off) |
| `--ytdlp-proxy` | off | also proxy the yt-dlp metadata fallback (bandwidth-heavy) |
| `--detailed` / `--no-detailed` | off (batch), on (single) | add the Sonnet detailed summary |
| `--out-root` / `--state-dir` | `output` / `state` | local mirror / bookkeeping folders |
| `--retry-failed` | — | re-run failed videos (also those parked after 3 failed runs); works without `--input` |
| `--retry-deferred` | — | re-run deferred videos; also bypasses cached permanent errors |
| `--force` | — | re-process finished videos (cheap, everything is cached) |
| `--dry-run` | — | print the plan and exit |

Exit code: `0` ok · `1` some videos failed · `2` the run was aborted (see `stopped_reason` in `summary.json`).

### Cloudflare R2 upload (optional)

Each result file can be uploaded to a Cloudflare R2 bucket, sorted into folders by category. **The same relative path is always written locally under `--out-root` (default `./output`), whether or not R2 is configured** — the local tree is an exact mirror of the bucket. Add to `.env`:

```
R2_ACCOUNT_ID=...
R2_ACCESS_KEY_ID=...
R2_SECRET_ACCESS_KEY=...
R2_BUCKET=my-bucket
R2_FOLDER=tubelens
# R2_ENDPOINT_URL=...   # optional override (e.g. EU-jurisdiction buckets)
```

Create the access key as an R2 API token with Object Read & Write on the bucket. `R2_FOLDER` is the key prefix (default example: `tubelens`; leave it empty for the bucket root). If `R2_BUCKET` is unset, nothing is uploaded; if it is set but a credential is missing, `tubelens` says which one and skips the upload.

Files land at `<R2_FOLDER>/<Category>/<ChannelName>/<YouTubeID>_<PascalCaseName>.md`, e.g. `tubelens/Health/hubermanlab/UCxxxxxxxxxxxx_SleepAndCircadianBiology.md`:

- **ChannelName:** the channel handle (e.g. `hubermanlab`). In single-video mode it comes from the video's uploader handle, falling back to the channel title, then `UnknownChannel`. Unsafe characters become `_`.
- **YouTubeID:** the video ID in single-video mode, the channel ID (`UC…`) in channel mode.
- **PascalCaseName:** a short Haiku call names what the content is about (2–5 words, no spaces), rather than copying the video or channel title. If the call fails, the PascalCased title is used.
- **Category:** the same Haiku model picks one folder from `R2_CATEGORIES` in `tubelens.py`, based on the content. A channel gets one category, based on its whole synthesis. Anything that fits none goes to `Uncategorized`. In batch/single-video mode name, category and language come from the *same* single Haiku call as the summary (channel mode still uses two small extra calls).

| Category | Covers |
| -------- | ------ |
| `Technology` | software, programming, AI, gadgets, internet |
| `Science` | physics, biology, space, nature, research |
| `Health` | medicine, nutrition, fitness, sleep, mental health |
| `Finance` | investing, markets, economics, crypto, personal finance |
| `Business` | startups, entrepreneurship, marketing, management, careers |
| `SelfImprovement` | productivity, habits, learning, mindset, motivation |
| `Spirituality` | meditation, yoga, spiritual teachers, prayer and chants, consciousness, manifestation |
| `Education` | tutorials, how-to, lectures, courses, explainers |
| `NewsAndPolitics` | current events, politics, policy, geopolitics, commentary |
| `HistoryAndCulture` | history, philosophy, religious studies, society, arts, books |
| `Entertainment` | comedy, gaming, film, music, sports, pop culture |
| `Lifestyle` | cooking, travel, home, DIY, fashion, relationships |

Edit `R2_CATEGORIES` to suit your channels; keep names PascalCase since they become folder names.

Things to know:
- In batch/single-video mode each video uploads two objects: the `.md` and its `.meta.json` sidecar ([schema](#metadata-sidecar-schema)). Uploads are verified (R2's ETag is compared with the MD5 of what was sent); a mismatch or network error is retried.
- Bad credentials / bucket / token permissions (`AccessDenied`, `InvalidAccessKeyId`, `NoSuchBucket`...) abort the run instead of failing every video.
- Channel mode uploads only the final result `.md`. Transcripts, summaries and manifests stay in the local cache, and the local result file is still written.
- The name and category are cached per ID (`<id>.name.json`, `<id>.category.json`), so re-runs overwrite the same object instead of creating duplicates. Delete those files to re-pick; the object under the old key is not removed.
- Channel mode: an upload failure is reported but doesn't fail the run. Batch mode: an upload that still fails after retries marks that video `failed` (the local files are kept; re-run to retry — nothing is re-fetched or re-summarized). The "no synthesis" placeholder (when no transcripts were found) is never uploaded.
- If the name/category cache is deleted and re-picked, the key may change; the old R2 object is not removed (tubelens warns when it detects this).

That's it. Skip to [Examples](#example-output) to see what you get.

---

## Deep Dive

For people who want to understand and customize.

### How it works

<p align="center">
  <img src="./assets/tubelens_github_social_card.png" alt="tubelens pipeline: list, fetch, map, reduce" width="700">
</p>

```
┌─────────────────────────────────────────────────────────────────┐
│                      tubelens pipeline                          │
└─────────────────────────────────────────────────────────────────┘

  Channel URL
      │
      ▼
  ┌──────────────────────────────────────────────────────────┐
  │ 1. LIST       yt-dlp --flat-playlist                     │
  │               (no downloads — just enumerate IDs)        │
  │               /videos tab (/shorts: --include-shorts)    │
  └──────────────────────────────────────────────────────────┘
      │  N video metadata records
      ▼
  ┌──────────────────────────────────────────────────────────┐
  │ 2. FETCH      youtube-transcript-api (parallel, 8 threads)│
  │               Prefers manual captions over auto-generated │
  │               Cached to .channel_cache/<handle>/<id>.json│
  └──────────────────────────────────────────────────────────┘
      │  N transcripts (some may be empty if captions disabled)
      ▼
  ┌──────────────────────────────────────────────────────────┐
  │ 3. MAP        Claude Haiku 5.5 (parallel, 4 threads)     │
  │               Per-video structured summary               │
  │               Prompt-cached prefix → 90% discount        │
  │               Cached as <id>.summary.json (same folder)  │
  └──────────────────────────────────────────────────────────┘
      │  N structured summaries (THESIS / CLAIMS / MODELS / TOPICS)
      ▼
  ┌──────────────────────────────────────────────────────────┐
  │ 4. REDUCE     Sonnet 5.5 default; Opus 5.5 via flag      │
  │               8-section thematic synthesis               │
  │               Auto-chunks if total > ~150k tokens        │
  │               Reused if videos + model unchanged         │
  └──────────────────────────────────────────────────────────┘
      │
      ▼
  <handle>_top<N>_result.md  (or <handle>_all_result.md with --limit 0)
      │  (optional, if R2_BUCKET is set)
      ▼
  ┌──────────────────────────────────────────────────────────┐
  │ 5. PUBLISH    Cloudflare R2 via boto3                    │
  │               Haiku picks a name + a category folder     │
  │               <R2_FOLDER>/<Cat>/<Channel>/<ID>_<Name>.md │
  └──────────────────────────────────────────────────────────┘
```

**Batch / single-video pipeline** (one job per video, many jobs in parallel):

```
 input (dir / CSV / txt / list) ──► dedupe across playlists ──► skip what the ledger says is finished
        │
        ▼
 1. META        YouTube Data API, 50 IDs per call (yt-dlp fallback)   ── private/deleted ⇒ deferred "unavailable"
 2. TRANSCRIPT  youtube-transcript-api, English only                  ── throttled + proxied + metered
                  no captions / no English / too short                ⇒ deferred (reason + available caption tracks recorded)
                  IpBlocked / 429 / timeout                           ⇒ retry with backoff on a fresh IP, circuit breaker
 3. ANALYZE     ONE Haiku call ⇒ summary + file name + category + language   (SKIP ⇒ deferred "model_skip")
 4. DETAILED    optional Sonnet/Opus pass (--detailed)
 5. STORE       output/<R2_FOLDER>/<Category>/<channel>/<ID>_<Name>.md + .meta.json  ──► verified R2 upload
        │
        ▼
 ledger.jsonl (done / deferred / failed) · runs/<id>/summary.csv · failed.csv · deferred.csv · index.jsonl
```

**Why this shape:** the map step is high-volume but easy (just summarize one video), so it runs on the cheapest model with caching. The reduce step is low-volume but hard (find patterns across hundreds of summaries), so it runs on a stronger model. This is the standard map-reduce pattern adapted for LLMs.

**Why caching matters:** transcripts and summaries are cached in `.channel_cache/<handle>/` (single videos in `.channel_cache/_videos/`; the R2 name and category picks are cached there too). Re-running with a tweaked synthesis prompt costs almost nothing — only the reduce step re-executes. Iterating on the prompt becomes effectively free. Transient YouTube errors (IP blocks, 429s) are not cached, so a retry resumes where it left off. The synthesis itself is cached by `<result>.manifest.json` (video IDs + reduce model), which does not track prompt edits — delete the result `.md` to force a re-run.

### Failure handling: retry, defer, resume

Every video ends in exactly one state, recorded in `state/ledger.jsonl` (last line per video wins; a torn last line after a crash is ignored):

| State | Meaning | What happens next |
| ----- | ------- | ----------------- |
| `done` | transcript fetched, analysis stored, local files written, R2 upload verified (when configured) | skipped on later runs; new playlist memberships are merged into its sidecar |
| `deferred` | **permanent** — retrying won't help | listed in `state/deferred.csv`; skipped until `--retry-deferred` |
| `failed` | **transient** error that survived all retries | retried automatically at the end of the run (`--retry-rounds`) and on the next run; listed in `runs/<id>/failed.csv` |
| *(not recorded)* | the run was aborted before the video was processed | simply stays pending; the next run picks it up |

**Deferred reasons:** `no_captions` (captions disabled) · `no_english_track` (other-language captions exist — the available tracks are recorded) · `no_transcript_found` · `unavailable` (private/deleted/invalid) · `age_restricted` · `po_token_required` · `too_short` (< 400 chars) · `model_skip` (Haiku judged it too short/off-topic).

**Retry rules.** Transient errors (`IpBlocked`, `RequestBlocked`, HTTP 429, timeouts, connection errors, Claude 429/5xx/overloaded, malformed model reply, R2 network errors / ETag mismatch) are retried per stage up to `--max-attempts` with exponential backoff + jitter (2 s, 4 s, ... or 5 s, 10 s, ... for blocks). Each retry exits from a new IP. Expensive earlier stages are never repeated: transcripts and analyses are cached on disk.

**Run-level safety nets** (they stop a bad situation from burning your quota):
- *Circuit breaker:* 5 consecutive IP-block errors pause all workers (60 s, doubling); a 4th trip aborts the run (`stopped_reason: blocked`).
- *Fatal errors abort the run:* invalid/forbidden Anthropic key, billing/credit problems, R2 credential/bucket errors, proxy budget reached, Ctrl-C (in-flight videos finish first).
- *Failure streak:* 25 consecutive failed videos abort the run (`too_many_failures`) — something systemic is wrong.
- *Parking:* a video that failed in 3 separate runs is skipped automatically (`[plan] ... parked`) so it can't eat your `--max-new` quota forever; `--retry-failed` tries it again.

**Resume.** There is no separate resume command: re-run the same command. Finished videos are skipped (ledger), so you continue where you stopped. `--retry-failed` / `--retry-deferred` without `--input` rebuild the job list from the ledger.

### Files tubelens writes

```
.channel_cache/            per-video transcripts & analyses (rebuilding costs time/money; safe to delete)
  _videos/<id>.json  <id>.analysis.json  <id>.detailed.json
output/                    local mirror of the R2 bucket  (--out-root)
  tubelens/Health/hubermanlab/dQw4w9WgXcQ_SleepScience.md
  tubelens/Health/hubermanlab/dQw4w9WgXcQ_SleepScience.meta.json
state/                     bookkeeping  (--state-dir)
  ledger.jsonl             last outcome per video: done / deferred / failed (+ playlists, error, key)
  deferred.jsonl|.csv      videos to revisit later, with reason + available caption languages
  index.jsonl              every sidecar, one JSON object per line (rebuilt each run; for the future UI/DB)
  channels.json            channelId → handle cache (Data API)
  proxy_usage.json         estimated proxy bytes per calendar month
  runs/<run_id>/summary.json   counts, settings, proxy estimate, uploaded_keys, every item
  runs/<run_id>/summary.csv    one row per video: status, stage, reason, retries, uploaded, r2_key, playlists...
  runs/<run_id>/failed.csv     feed back with --input, or just use --retry-failed
```

"Which files were uploaded in this run?" → `summary.csv` rows with `uploaded=True` (or `uploaded_keys` in `summary.json`).

### Metadata sidecar schema

Each video has `<ID>_<Name>.meta.json` next to its `.md` (and in R2). This is the contract for the future UI/search index — the files are the source of truth, any database is a rebuildable index. `schema_version` is bumped on breaking changes.

```json
{
  "schema_version": 1, "kind": "video",
  "video_id": "dQw4w9WgXcQ", "url": "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
  "title": "...", "channel": "hubermanlab", "channel_id": "UC...", "channel_title": "...",
  "upload_date": "20250102", "published_at": "2025-01-02T03:04:05Z", "duration_seconds": 605, "is_short": false,
  "language": "en", "audio_language": "", "transcript_language": "en", "transcript_kind": "manual|auto",
  "transcript_chars": 41210,
  "category": "Health", "friendly_name": "SleepScience",
  "thesis": "one-line thesis from the summary", "topics": ["sleep", "health"],
  "playlists": [{"name": "Imp", "id": "PL...", "visibility": "Private", "added_at": "2023-05-27T13:57:04+00:00"}],
  "r2_key": "tubelens/Health/hubermanlab/dQw4w9WgXcQ_SleepScience.md",
  "r2_meta_key": "tubelens/Health/hubermanlab/dQw4w9WgXcQ_SleepScience.meta.json",
  "models": {"summary": "claude-haiku-5-5", "detailed": ""},
  "generated_at": "2026-11-14T02:00:00+00:00"
}
```

`playlists` is the only field that changes after creation (kept out of the `.md` front matter for that reason). The `.md` front matter holds the stable fields: `video_id, title, channel, url, category, language, upload_date, duration_seconds, generated`.

### Proxy & bandwidth budget

- **Only transcripts use the proxy.** Metadata comes from the YouTube Data API (direct, tiny); yt-dlp is only a fallback and is direct unless `--ytdlp-proxy`. Webshare's rotating endpoint (`p.webshare.io`, username suffix `-rotate`) assigns a new IP per connection; tubelens sends `Connection: close` so every request is a new IP.
- **Metering.** Each proxied request's bytes (compressed body + headers + an assumed ~6 KB TLS handshake) are summed per video (`proxy_kb_est` in `summary.csv`), per run and per calendar month (`state/proxy_usage.json`). `--proxy-budget-mb` (default 900 of the 1 GB plan) stops the run cleanly (`stopped_reason: proxy_budget`, exit 2); the next run in the same month stops immediately. **These are estimates** — urllib3's internal 429 retries aren't visible to the meter. Compare with the Webshare dashboard after a test run.
- **Measure first.** Run `--max-new 20`, then compare `proxy_estimate.run_bytes` in `summary.json` with the dashboard's delta to get real MB/video. At ~0.5–1 MB/video a 1 GB plan covers roughly 1,000–2,000 videos a month (~33–66/day); a 5,000-video backlog is therefore 2–4 months, or a bandwidth top-up. `--proxy-mode fallback` (direct first, proxy only on retry) stretches the budget but exposes your home IP.
- Without `WEBSHARE_*` credentials, transcripts go direct from your IP (tubelens prints a notice).
- Each worker thread has its own `YouTubeTranscriptApi` instance (the library is not thread-safe). `--proxy-mode` applies to batch/single-video mode; channel mode keeps its original behaviour (proxy whenever credentials exist).

### Cost breakdown

<p align="center">
  <img src="./assets/tubelens_cost_comparison.png" alt="Cost comparison between naive summarization and map-reduce" width="700">
</p>

**Default run (20 videos, Sonnet for reduce):**

| Step    | Model        | Cost          | Notes                                          |
| ------- | ------------ | ------------- | ---------------------------------------------- |
| List    | (yt-dlp)     | $0.00         | Local, no API                                  |
| Fetch   | (transcript) | $0.00         | Local, no API                                  |
| Map     | Haiku 5.5    | ~$0.03–0.05   | 20 videos, prompt caching active               |
| Reduce  | Sonnet 5.5   | ~$0.05–0.10   | Single call                                    |
| **Total** |            | **~$0.10**    | Most channels' first run lands here            |

**Full channel run (`--limit 0`, ~200 videos, Opus for reduce):**

| Step    | Model        | Cost          |
| ------- | ------------ | ------------- |
| Map     | Haiku 5.5    | ~$0.30–0.50   |
| Reduce  | Opus 5.5     | ~$0.30–0.50   |
| **Total** |            | **~$0.60–1.00** |

Re-runs (after editing the synthesis prompt) cost only the reduce step — typically $0.05–0.50 depending on model.
R2 upload adds two tiny Haiku calls (name + category) per result, once per ID — fractions of a cent.


**Token math, simplified:**
- Map step: `N × (~150 tokens prompt + ~6,000 tokens transcript + ~250 tokens output)`. The static prompt prefix is cached, billing at ~10% of normal input rate after the first call.
- Reduce step: `~600 chars × N summaries ≈ 30k tokens input + 4k tokens output`. Single call (or chunked for very large channels).

**More expensive scenarios:**
- Channels with very long videos (1hr+ podcasts): map cost scales linearly with transcript length. Consider lowering `TRANSCRIPT_TRUNCATE` in the script.
- Huge channels (summaries over ~600k chars, several hundred videos or more) trigger the chunked reduce + merge pass. Adds maybe $0.50.

**Batch / backlog (5,000 playlist videos).** *Estimates derived from the numbers above, not verified against current price lists:*
- Haiku-only (default): ~$0.002–0.005 per video ⇒ roughly **$10–25** for 5,000.
- With the Sonnet detailed pass (`--detailed`): ~$0.02–0.05 per video more ⇒ **$100+**. Use it per video, not for the backlog.
- Name + category + language are folded into the single Haiku call (no extra calls).
- Ongoing 20–30 videos/week ≈ 100/month ≈ cents.
- Non-Latin scripts (Hindi, Telugu) tokenize into several times more tokens per word — relevant when non-English support is added.

### Example output

A run on a hypothetical productivity channel produces a result file (`<handle>_top20_result.md`) like:

```markdown
1. CHANNEL THESIS
This channel argues that productivity is fundamentally a problem of attention
management, not time management. The creator combines cognitive science
research with personal experimentation to challenge mainstream "hustle"
narratives, advocating instead for deep work, deliberate rest, and systems
thinking applied to personal workflows.

2. TOP 8-12 RECURRING THEMES
- Deep work vs shallow work (appears in ~40% of videos): the distinction
  between focused, cognitively demanding work and reactive busywork...
- Energy management over time management (~30%): sleep, nutrition, and
  exercise as productivity infrastructure...
- The myth of multitasking (~20%): citing Sophie Leroy's "attention residue"
  research repeatedly...
[...]

3. CORE MENTAL MODELS / FRAMEWORKS
- "Attention is the substrate of thought" — recurring framing where focus
  is treated as the limiting reagent
- Two-list system (priorities vs everything else)
- Energy as a renewable resource that requires deliberate replenishment
[...]

4. STRONGEST SPECIFIC CLAIMS
- "Switching tasks costs 23 minutes of refocus time on average" — cited
  in 4 different videos, attributed to UC Irvine research
- "I cut my email checks from 30/day to 3/day and shipped 2x more code"
  — personal experiment from "My Productivity Stack 2024"
[...]

5. EVOLUTION OVER TIME
Earlier videos (2021-2022) focused heavily on tools and apps (Notion, Roam,
Obsidian). Pivoted around mid-2023 toward systems and habits, with a
notable skepticism toward tool-switching that wasn't present earlier...

6. CONTRADICTIONS OR TENSIONS
- Advocates "single-tasking" but features productivity stacks involving
  6+ apps in workflow videos
- Says "outputs over inputs" repeatedly but tracks input metrics
  (hours read, courses completed) in self-reviews
[...]

7. WHAT'S MISSING
For a channel about productivity, surprising silence on:
- Compensation/career strategy as a productivity multiplier
- Team productivity (everything is solo-creator framed)
[...]

8. WHO SHOULD WATCH
Knowledge workers and solo creators looking for evidence-backed alternatives
to mainstream productivity advice, comfortable with reading-heavy "thinking
out loud" videos rather than tactical tutorials.
```

The format is consistent across any channel because the synthesis prompt enforces it. Run it on a finance channel and you'll get the same eight sections, just with different content.

### Customizing the synthesis prompt

This is the highest-leverage knob. The synthesis prompt lives in `tubelens.py` as `REDUCE_PROMPT`. The default extracts thesis / themes / mental models / claims / evolution / contradictions / gaps / audience.

**You can replace any section with what you actually want.** Examples:

- For a finance channel:
  > "Add a section: PORTFOLIO ALLOCATIONS the creator has actually recommended, with dates, and whether they've reversed any positions."

- For a self-help channel:
  > "Add a section: CONCRETE PROTOCOLS — every actionable practice the creator has prescribed, grouped by domain (sleep, focus, social), with dosage/duration where specified."

- For a tech channel:
  > "Add a section: TOOLS / FRAMEWORKS / PEOPLE referenced more than once, with frequency counts. Flag which ones the creator endorses vs criticizes vs just mentions."

- For a political/news channel:
  > "Add a section: FACTUAL CLAIMS that could be fact-checked, separated from opinion. Flag any claims that appear to contradict mainstream sources."

Edit `REDUCE_PROMPT` (keep the `{n}` and `{summaries}` placeholders; double any literal braces as `{{` `}}`), delete the previous result `.md` so the synthesis cache is bypassed, re-run with `--reduce-model sonnet` for cheap iteration, then switch to `opus` for the final pass. The map cache ensures only the reduce step re-runs.

**Batch/single-video analysis.** `MAP_INSTRUCTIONS` is also the summary format of the batch pipeline; `_analysis_instructions()` appends the `NAME` / `CATEGORY` / `LANGUAGE` trailer that `parse_analysis()` reads (a reply without a valid trailer is retried). If you change the summary format, keep the `THESIS:` and `TOPICS:` lines — the sidecar's `thesis` and `topics` are parsed from them. To force re-analysis delete `.channel_cache/_videos/<id>.analysis.json`.

**You can also customize the map prompt** (`MAP_INSTRUCTIONS` in the script) to extract different per-video signals. If you change the map prompt, delete `.channel_cache/<handle>/*.summary.json` (and the previous result `.md`) to force re-summarization. Single-video detailed summaries use `DETAILED_SUMMARY_PROMPT` (cached per video + model as `<id>.detailed.json`).

### Caveats

- **Auto-generated captions are noisy.** Filler words, mishears on jargon and proper nouns. The synthesis is robust to this in aggregate but individual claims may be slightly garbled. For channels with manual captions (rare but some creators do this), quality jumps significantly.
- **Some videos disable captions entirely.** They're skipped, as are transcripts under 400 characters. Typically <10% of a channel.
- **English captions only.** Only `en`, `en-US` and `en-GB` transcripts are fetched. In batch mode other-language videos are **deferred** (`no_english_track`, with the available caption languages recorded in `deferred.csv`) so they can be handled by a later version; Hindi/Telugu/Sanskrit support is deliberately not built yet.
- **YouTube may block or rate-limit you.** See [Proxy & bandwidth](#proxy--bandwidth-budget), `--delay`, `--workers` and `--transcript-workers` (channel mode).
- **Shorts detection** uses duration ≤ 60 s (or a `/shorts/` URL); YouTube now allows longer Shorts.
- **Music-heavy or visual-heavy channels won't work well** — if the value is in the visuals, transcripts capture little. Don't run this on a cooking channel and expect recipes.
- **Whisper fallback isn't built in yet** but is on the roadmap. Would let you process channels without captions at the cost of audio downloads + Whisper API.

### Tests

An offline suite (fake YouTube, Claude and R2 — no network, no API cost) covers parsing, throttling, retries, deferral, circuit breaker, proxy budget, ledger/resume, playlist merging, R2 verification and channel-mode regression:

```bash
pip install pytest
pytest -q tests
```

### Roadmap

See [Project context](#project-context-decisions-deferred-work-pending-tasks) for the full, prioritised list. Short version: scheduled "inbox playlist" ingestion, non-English / no-caption handling, DB sync + UI, then (only if needed) a browser extension. PRs welcome — keep them focused.

## Project context (decisions, deferred work, pending tasks)

*Written so a fresh session (or a new contributor) can pick up without the original conversation. Dated Nov 2026.*

### Goal and constraints
- Personal knowledge base: ~5,000 videos across ~20 personal playlists (Google Takeout CSVs), then ~20–30 new videos a week. Single user; **ROI and low recurring cost come first**.
- Output: Markdown + metadata in a Cloudflare R2 bucket, organised `<R2_FOLDER>/<Category>/<Channel>/<ID>_<Name>.md`. A React/Next.js UI over R2 (hosted on Cloudflare per the user's platform blueprint: Workers, Neon Postgres, Better Auth, GitHub Actions) comes later and is a **separate project**.
- Webshare rotating-residential plan, **1 GB/month**. Backlog pace acceptable: 50–100 videos/day.

### What exists now (this version)
- Batch mode, single-video mode and channel mode (unchanged behaviour; channel mode now also mirrors locally).
- Throttle + rotating proxy + bandwidth metering/budget; retry/defer/abort taxonomy; circuit breaker; ledger (resume); run summaries; deferred list; local mirror of R2; sidecar JSON; `index.jsonl`; offline tests.

### Key decisions (and why)
| Decision | Rationale |
| -------- | --------- |
| Metadata from the **YouTube Data API**, yt-dlp only as a direct fallback | yt-dlp pulls whole watch pages (~1–3 MB/video, estimate) — impossible on a 1 GB proxy plan for 5,000 videos; the API is free, official and returns 50 videos per call. It also reveals private/deleted videos up front, saving transcript bandwidth. |
| Proxy used **only for transcripts**; metered; `--proxy-budget-mb` | The binding constraint is proxy bandwidth, not compute. |
| Global throttle 1 s + jitter, 4 workers, LLM/upload outside the limiter | 100 ms is too aggressive for YouTube; the delay only needs to gate YouTube requests. |
| **Haiku-only** for batch; Sonnet detailed pass opt-in (`--detailed`) | 5,000 × Sonnet is $100+ vs ~$10–25 for Haiku. Detailed summaries on demand. |
| **Stay on Anthropic**; no OpenAI/Gemini/Grok for now | Provider savings on this volume are ~$5–15 once and pennies/month; a second SDK, retuned prompts and format quirks cost more than that. Revisit **Gemini** (native audio/video, strong Indic languages) for the deferred multilingual/no-caption set. *(Prices not verified.)* |
| **No local open-weight LLMs** for summarization | DeepSeek 671B can't fit 24 GB at usable quantization (the R1-"distill" models are different, smaller models); a 14–32B 4-bit model would take ~a day of GPU for 5,000 videos to save ~$10–25, with lower quality (esp. Telugu/Sanskrit), and can't back a hosted service. The GPU is better used for **Whisper** (faster-whisper) later. |
| Playlist = **metadata**, not a folder | A video can be in several playlists; folders would duplicate files. Memberships merge; the sidecar is updated in place. |
| Local tree == R2 tree; key computed *before* writing; uploads verified by ETag | One layout to reason about; local-first so a failed upload never loses work. |
| **Sidecar JSON is the source of truth**; any DB is a rebuildable index | No lock-in; the UI can start on `index.json` and add a DB later. |
| Future index DB = **Postgres on Neon** (not SQLite/NoSQL/D1) | Matches the user's platform standard; the data is small (thousands of rows) and relational (video↔playlist many-to-many); Postgres FTS covers search. A DB-less first UI (client-side search over `index.json`) is fine. |
| Permanent non-successes are **deferred, not failed**; transient failures retried; fatal errors abort | Keeps "needs a better approach later" (non-English, no captions) separate from "try again". Deferred file is re-feedable (`--input state/deferred.csv --retry-deferred`). |
| Ledger instead of a `--resume` command | Re-running the same command is the resume; also gives idempotent daily runs (`--max-new`). |
| Added a **Spirituality** category | The playlists (Sadhguru, Manifest, LearnPrayers, Binaural...) don't fit the original list. Edit `R2_CATEGORIES` freely. |
| One `YouTubeTranscriptApi` instance **per thread** | The library documents that instances are not thread-safe; the old code shared one. |

### Behaviour changes vs the previous version
- Single-video reports now go to the mirror (`output/...`) with sidecar + ledger entry; `--output` makes an extra copy (previously `<video_id>_result.md` in the cwd). Single video still defaults to the detailed summary.
- `process_single_video` and the lenient `fetch_video_metadata` were removed (replaced by the job pipeline / strict metadata functions).
- `publish_to_r2` (channel mode) now always writes the local mirror, so it makes its two small Haiku calls (name, category) even when R2 isn't configured.
- New dependency: `requests` (was only transitive); new optional env var `YOUTUBE_API_KEY`.

### Deferred on purpose (not built)
1. **Non-English videos (Hindi, Telugu, Sanskrit) and videos without captions.** Today they are recorded in `state/deferred.csv` with the available caption languages. Planned approach to evaluate later: fetch the original-language track (manual > auto), have Claude write the English summary directly (don't use YouTube's auto-translate: ASR + machine translation compounds errors); script-aware truncation (Devanagari/Telugu use several times more tokens/word); a `transcript_only` status for chants/music; for no-caption videos **Whisper** on the local GPU or Gemini audio/video input. Sanskrit ASR is weak everywhere — expect manual captions only.
2. **Service / browser extension.** Preferred cheap path first: an **unlisted "tubelens-inbox" playlist** you add videos to with one tap, polled by a scheduled GitHub Action running this CLI through the proxy (~30 MB/month at 30 videos/week). Needs the ledger kept in R2 (runners are ephemeral). A **browser extension** (MV3) + Cloudflare Worker `/api/v1/ingest` + Haiku + R2 is possible: the extension would read the transcript in your own browser (your IP/session, zero proxy bytes), because Azure/Cloudflare cloud IPs are blocked by YouTube anyway — so an Azure Function adds nothing. Risk: YouTube's timedtext/PO-token changes may force scraping the transcript panel. Build only if the playlist workflow annoys you.
3. **UI and database.** Separate project (Next.js on Cloudflare Workers, Neon Postgres via Hyperdrive, Better Auth). Needs: a sync script that upserts sidecars into Postgres (`videos`, `playlists`, `video_playlists`, `runs`, `run_items`, tsvector search) — or start with `index.json` + client-side search.
4. Whisper fallback; multi-channel comparison; `--since/--until`; RAG `--query`; playlist/channel sidecar (`kind: "channel"` isn't written yet).

### Pending tasks (suggested order)
1. Create a YouTube Data API key; add `YOUTUBE_API_KEY` to `.env` and `.env.example`; add `output/`, `state/`, `.channel_cache/` to `.gitignore`.
2. Smoke test: `python tubelens.py --input playlists/ --dry-run`, then `--max-new 2` (check `output/`, the R2 bucket and the R2 token's Object Read & Write permission).
3. Bandwidth test: `--max-new 20`; compare `summary.json → proxy_estimate` with the Webshare dashboard; set `--proxy-budget-mb`; decide on a bandwidth top-up or the 2–4-month pace.
4. Start the backlog: `--max-new 50` daily (cron/Task Scheduler), priority playlists first via `--only-playlists`.
5. Review `state/deferred.csv` after the first big run (reason mix, which languages) to size the non-English work.
6. Phase 2: inbox-playlist poller (GitHub Action) + ledger in R2.
7. Phase 3: DB sync + UI (separate repo).
8. Later: non-English / no-caption pipeline; optional extension.
9. Small tech debt: channel-mode sidecar; cleanup of orphaned R2 objects when a key changes; token-aware truncation.

### Assumptions and unverified items
- Proxy MB/video, Haiku/Sonnet per-video costs and the Telugu/Hindi token ratios are **estimates**.
- Current model names/prices were not re-checked; model IDs live at the top of `tubelens.py`.
- Webshare's terms and YouTube's rate-limit behaviour can change; the circuit breaker and `--proxy-budget-mb` are the guard rails.
- Google Takeout's `playlists.csv` columns are matched by name (`Playlist ID`, `Playlist Title (Original)`, `Playlist Visibility`, ...); unknown layouts degrade to filename-only playlist names.

### Quick command reference
```bash
python tubelens.py --input playlists/ --dry-run            # plan
python tubelens.py --input playlists/ --max-new 50         # daily backlog run
python tubelens.py --retry-failed                          # after transient failures
python tubelens.py --input state/deferred.csv --retry-deferred   # revisit deferred (after improving the code)
python tubelens.py dQw4w9WgXcQ                             # one video, detailed
python tubelens.py "https://www.youtube.com/@channel" --limit 50   # channel synthesis
pytest -q tests                                            # offline tests
```

### License

MIT. See `LICENSE`.

### Acknowledgments

Built on top of:
- [yt-dlp](https://github.com/yt-dlp/yt-dlp) — the tireless YouTube extraction toolkit
- [youtube-transcript-api](https://github.com/jdepoix/youtube-transcript-api) — clean transcript fetching
- [boto3](https://github.com/boto/boto3) — S3-compatible uploads to Cloudflare R2
- [Anthropic Claude](https://www.anthropic.com/) — Haiku 5.5 for map, Sonnet 5.5 / Opus 5.5 for reduce