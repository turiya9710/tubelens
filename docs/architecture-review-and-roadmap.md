# tubelens — Architecture Critique, Zero-Cost Cloud Blueprint, RAG/GraphRAG Design, Execution Plan & Content Kit

> **Date:** December 30, 2026  
> **Scope:** Full audit of `tubelens` (`HEAD` at `b6af0bf`), empirical analysis of live `state/` and `output/` artifacts (525 ledger entries, 380 indexed reports), architectural improvements, R2 Reader + Ingestion UI, zero-cost deployment comparison (Local / Cloudflare / AWS / GCP / Azure), web-scale readiness, RAG/GraphRAG on R2, security hardening, parallelized execution roadmap with copy-paste prompts, token cost estimates, blind spots, and slide/LinkedIn/Substack content kit.

---

## Table of Contents

1. [Executive Summary & Real-World Audit Snapshot](#1-executive-summary--real-world-audit-snapshot)
2. [Deep Critique of the Current App](#2-deep-critique-of-the-current-app)
3. [Engineering Improvements & Robustness Plan](#3-engineering-improvements--robustness-plan)
4. [UI Design: R2 Report Reader + Ingestion Console](#4-ui-design-r2-report-reader--ingestion-console)
5. [Deployment Options: Aiming for $0/Month](#5-deployment-options-aiming-for-0month)
6. [Web-Scale Utility Analysis (1K → 1M+ Videos & Multi-Tenant)](#6-web-scale-utility-analysis-1k--1m-videos--multi-tenant)
7. [RAG & GraphRAG on R2 Storage](#7-rag--graphrag-on-r2-storage)
8. [Security Hardening & Threat Model](#8-security-hardening--threat-model)
9. [What You Might Have Missed](#9-what-you-might-have-missed)
10. [Prioritized Roadmap, Parallel Dependencies & Ready-to-Use Prompts](#10-prioritized-roadmap-parallel-dependencies--ready-to-use-prompts)
11. [Token & Infrastructure Cost Estimates](#11-token--infrastructure-cost-estimates)
12. [Slide Notes, LinkedIn Post, Substack Article & Screenshot Prompts](#12-slide-notes-linkedin-post-substack-article--screenshot-prompts)

---

## 1. Executive Summary & Real-World Audit Snapshot

`tubelens` is a **remarkably thoughtful, well-tested CLI tool** for a personal knowledge base. Its core engineering instincts — local-first mirroring of R2 keys, sidecar JSON as source of truth, append-only crash-tolerant ledger, per-thread `YouTubeTranscriptApi` instances, rate limiting + circuit breaking, ETag-verified uploads, and a strong offline test suite (`tests/test_batch.py`, 491 lines) — are far above average for a single-file script.

However, **running an empirical audit on your live `state/` and `output/data/` artifacts exposes real-world cracks that assumptions alone missed:**

| Metric | README Assumption | Actual Measured Reality (`state/` & `output/data/`) | Impact |
| --- | --- | --- | --- |
| **Ledger outcomes** | Mostly `done` | **525 total:** `378 done` (72.0%), **`146 deferred` (27.8%)**, `1 failed` | Nearly 1 in 3 videos never finishes under English-only captions. |
| **Deferred breakdown** | "<10% no captions" | `no_english_track`: **88** (59 `hi`, 19 `te`, 10 other) · `unavailable`: **39** · `no_captions`: **11** · `model_skip`: **5** · `too_short`: **3** | Non-English Indic videos (Hindi/Telugu) are **16.8%** of your backlog. |
| **Proxy bandwidth / done video** | `~0.5–1.0 MB/video` (1,000–2,000/mo) | **904.4 MB est. / 378 done = `2.39 MB/done video`** | Hits the 900 MB budget at **~375 videos/mo** — a 5,000-video backlog takes **~13 months** instead of 2–4 months! |
| **Budget abort behavior** | Stops cleanly | Hit cap Nov 23, 2026 (`2026-11: 946,592,778 bytes`), causing **3 aborted runs** (`proxy_budget`) | Budget worked exactly as designed — validating your safety net. |
| **Blank `published_at`** | Populated by Data API | **380 / 380 (100.0%) blank** | `_ytdlp_metadata()` never populates `published_at`, so timeline UIs cannot sort reliably. |
| **Empty `topics` array** | Parsed from `TOPICS:` | **13 / 380 (3.4%) empty** (`[]`) | All 13 caused by Haiku returning multiline bullets under `TOPICS:\n- ...`, which `_extract_topics()` misses. |
| **Silent transcript truncation** | "First 25k captures thesis" | **112 / 380 (29.5%) > 25,000 chars** (avg `29,548`, median `16,423`, max **`199,785`**) | Long podcasts lose up to **87.5%** of their content silently before summarization. |
| **Caption quality** | Manual preferred | `59 manual` (15.5%) vs **`321 auto` (84.5%)** | Proper nouns, numbers, and jargon are noisy; affects RAG/entity extraction quality. |
| **Orphaned sidecars** | Mirror == ledger | **380 sidecars vs 378 `done`** (`E8RE4_4-kT4_TaoistMirrorLaw.md` unmatched) | Key drift or re-run leaves stale files in local mirror and R2. |
| **Auth failure classification** | Fatal codes abort | Run `20261230T193547-6f6b` logged R2 `Unauthorized` as *transient* `failed` | `Unauthorized` is missing from `_R2_FATAL_CODES`. |
| **Shorts captured** | Supported | **0 / 380** marked `is_short: true` | Either none were in the batch or >60s Shorts slipped past `0 < duration <= 60`. |
| **Corpus footprint** | Compact | **15 MB** (`output/data`), **2.1 MB** (`state`), **242 unique channels**, 12 categories | Easily fits in **free tiers** (R2 10 GB, Neon 1 GB, D1 5 GB, Vectorize 5M dims). |

### Bottom-Line Recommendation
1. **Do NOT rewrite everything before shipping value.** First fix the 5 small high-impact bugs in `tubelens.py` (fatal `Unauthorized`, multiline `TOPICS:`, `resp.usage` cost logging, `thinking` control, `.gitignore` `*.json` footgun + CRLF `.gitattributes`).
2. **Adopt a Cloudflare-first $0/month architecture** for the **UI + R2 Reader + RAG/GraphRAG + Auth**, while keeping **YouTube transcript fetching OFF cloud IPs** (either local scheduled runner, GitHub Actions + Webshare, or a lightweight browser extension / unlisted "inbox playlist").
3. **Treat `tubelens` as a personal-utility-first product** — you can scale it cleanly to ~50K videos at near-$0/month infra. Going true **web-scale multi-tenant SaaS** triggers non-technical blockers (YouTube ToS, copyright on redistributed full transcripts, residential proxy economics at scale) that must be solved via product design (user-supplied/browser-extracted transcripts, summaries-only public mode, BYOK).

---

## 2. Deep Critique of the Current App

### What Works Exceptionally Well (Keep These)
- **Clean map-reduce & single-call batch optimization:** Combining summary + `NAME` + `CATEGORY` + `LANGUAGE` into one prompt-cached Haiku call (`_analyze_once`, `tubelens.py:1599`) is smart cost engineering.
- **Sidecar-as-source-of-truth contract:** Separating mutable `playlists` into `.meta.json` (`build_sidecar`) while keeping `.md` front matter immutable makes eventual DB/RAG re-indexing trivial and lock-in free.
- **Resilience primitives:** `ProxyMeter` (`tubelens.py:440`), `RateLimiter`, `CircuitBreaker`, atomic temp-file-and-`os.replace()` writes, torn-line-safe `Ledger` (`tubelens.py:1732`), and ETag MD5 verification in `r2_put` (`tubelens.py:1100`).
- **Offline test suite:** `tests/test_batch.py` covers parsing, retries, circuit breaker, proxy budget, fallback mode, ETag mismatch, ledger compaction, and channel-mode regression with zero API spend.
- **Honest README documentation:** Explicit decisions table, caveats, and deferred work make onboarding effortless.

### Critical Flaws & Bugs Found

#### 1. **2,686-Line Single-File Monolith (`tubelens.py`)**
Everything — CLI parsing, YouTube API client, yt-dlp wrapper, transcript fetching, proxy metering, Anthropic LLM calls, prompt strings, R2 S3 publishing, ledger persistence, CSV ingestion, and reporting — lives in one file with **module-level mutable globals** (`CACHE_DIR`, `CHANNEL_ID`, `OUT_ROOT`, `STATE_DIR`, `PROXY_MODE`, `PROXY_METER`, `_R2_CLIENT`).
- **Why it hurts:** Impossible to reuse cleanly from a web worker, FastAPI server, queue consumer, or GitHub Action without monkeypatching globals; hard to test units in isolation; blocks parallel feature PRs due to guaranteed merge conflicts.

#### 2. **Zero Token/Cost Observability & Blind Thinking-Token Spend**
`response_text(resp)` (`tubelens.py:127`) reads `resp.content`, notes that *"Claude 5.x models think by default"*, and raises `max_tokens` to `4000` (map) / `16000` (reduce/detailed) — **but never configures `thinking` budget/effort and never records `resp.usage` (`input_tokens`, `output_tokens`, `cache_read_input_tokens`, `cache_creation_input_tokens`)**.
- **Why it hurts:** Hidden thinking tokens billed at output rate ($0.50/MTok Haiku, $10/MTok Sonnet) can silently multiply per-video cost **3×–10×** with zero visibility in `summary.json` or `ledger.jsonl`.

#### 3. **Fragile Regex Parsing of LLM Output Instead of Structured Outputs**
`parse_analysis()` (`tubelens.py:1547`) and `_extract_topics()` (`tubelens.py:1576`) rely on regexes over freeform text.
- **Proven failure:** **13 of 380 real videos (3.4%) have `"topics": []`** because Haiku emitted:
  ```markdown
  TOPICS:
  - Viral food trends
  - Cocoa and pistachio supply
  ```
  while `_extract_topics()` only captures the remainder of the `TOPICS:` line.
- **Fix:** Use Anthropic **Structured Outputs / Tool Use (`json_schema`)** to guarantee typed `thesis`, `claims[]`, `models[]`, `topics[]`, `entities[]`, `name`, `category`, `language`, `skip`.

#### 4. **Missing Fatal Auth Code in R2 Upload (`_R2_FATAL_CODES`)**
`_R2_FATAL_CODES` (`tubelens.py:1082`) lists `{"AccessDenied", "InvalidAccessKeyId", "SignatureDoesNotMatch", "NoSuchBucket"}`, omitting **`Unauthorized`** (and `ExpiredToken`, `InvalidToken`, `AccountProblem`).
- **Proven failure:** Run `20261230T193547-6f6b` hit `ClientError: ... (Unauthorized)` and recorded it as a retryable `failed` video instead of aborting with `r2_auth` (exit code 2).

#### 5. **Silent 25,000-Char Truncation (`TRANSCRIPT_TRUNCATE`, `tubelens.py:138`)**
`112 / 380` real videos (**29.5%**) exceed 25,000 chars (max: `199,785` chars ≈ 50K tokens). A 2-hour podcast loses its final 90 minutes — often where conclusions, action items, and contradictions live!
- **Better approach:** Token-aware chunking (or head+middle+tail sampling for ultra-long videos, or full transcript on Haiku 5.5 since prompts ≤100K tokens are all in the **$0.10/MTok** tier!).

#### 6. **Metadata Parity Gap (`published_at`, Shorts >60s)**
- `_ytdlp_metadata()` (`tubelens.py:1331`) leaves `published_at=""` (so **100% of current 380 videos** have blank `published_at`).
- Both `video_from_api_item()` and `_ytdlp_metadata()` detect Shorts via `0 < duration <= 60`, even though YouTube expanded Shorts up to **3 minutes** (180s) in late 2024.

#### 7. **Proxy Bandwidth Metering Blindness & Inefficiency**
- `MeteredSession` (`tubelens.py:480`) estimates `2.39 MB/done video` — **~3–5× higher** than the README estimate (`0.5–1.0 MB`). Likely causes: `list()` fetches full watch page HTML + timedtext endpoint + TLS overhead + 27.8% deferred videos still paying transcript-list fetch bytes!
- `_get_transcript_api()` (`tubelens.py:526`) sends requests through the proxy **even for `no_english_track` / `no_captions`** videos, burning bandwidth on videos that yield zero reports.
- `ProxyMeter.save()` runs inside `finally:` of *every* video across concurrent threads (unnecessary disk thrashing with atomic rewrite per video).

#### 8. **Single-Process File-Based State & Global Manifest Blindness**
- `Ledger` (`tubelens.py:1732`) keeps everything in local `state/ledger.jsonl` — breaks immediately in ephemeral CI (GitHub Actions), containers, or multi-worker cloud runs.
- `_synthesis_fingerprint()` (`tubelens.py:808`) ignores prompt edits, model version changes, and transcript edits — only hashes `model + video_ids` using **MD5**.
- `write_index()` (`tubelens.py:2209`) reads every `.meta.json` sequentially on every run — fine at 380 files, slow at 50,000 files, and doesn't upload `index.json` / `index.jsonl` to R2 for the UI!
- `_refresh_done_playlists()` (`tubelens.py:2240`) only logs and continues if R2 upload fails — silently leaving local and R2 sidecars out of sync.

#### 9. **Repository & Tooling Hygiene Issues**
- `.gitignore` contains a **blanket `*.json` rule**! That will silently ignore future `package.json`, `tsconfig.json`, `wrangler.json`, `manifest.json`, and schema files!
- `.zchannel_cache/` (old leftover folder from Oct 30) is **not** in `.gitignore`.
- Staged changes in `git status` show pure **CRLF/LF line-ending churn** (`tests/conftest.py`: 362+/362-, `tests/test_batch.py`: 982+/982-) — no `.gitattributes` file exists.
- `COMMIT_MGS.txt` (typo in filename) and `output/old/` sit cluttering the workspace.
- No `pyproject.toml`, no linter/formatter (`ruff`), no type checker (`mypy`/`pyright`), no CI workflow (`.github/workflows/ci.yml`).
- `R2_FOLDER` in `.env.example` is `tubelens/results`, in README is `tubelens`, and in live `state/index.jsonl` is `data` — inconsistent defaults.

#### 10. **Channel Mode vs Batch Mode Drift**
- Channel mode skips `Ledger`, skips `.meta.json` sidecar (`kind: "channel"`), skips `RateLimiter`, skips `CircuitBreaker`, skips `ProxyMeter.check()`, ignores `--proxy-mode`, and makes **2 extra Haiku calls** (name + category) instead of folding them in.
- Channel mode caches in `.channel_cache/<handle>/` while single/batch mode caches in `.channel_cache/_videos/` — running a channel AND a playlist containing videos from that channel fetches and summarizes the **same video twice**!

#### 11. **Non-English & Audio-Only Blind Spot**
With **59 Hindi** and **19 Telugu** videos already deferred in just the first 525 entries (plus 11 `no_captions`), **~19% of your real backlog** is silently stuck in `deferred.csv`.

#### 12. **Stale/Inconsistent Key Naming Risk**
`build_key()` (`tubelens.py:1066`) embeds LLM-generated `friendly_name` and `category` inside the object key (`<folder>/<Category>/<Channel>/<ID>_<Name>.md`). Any re-categorization creates a **new R2 object and orphans the old one** (already happened once: `E8RE4_4-kT4_TaoistMirrorLaw.md`). Using an immutable canonical key (e.g., `videos/<video_id>.md` + human-readable slug stored in metadata, OR automated orphan deletion) eliminates drift forever.

---

## 3. Engineering Improvements & Robustness Plan

### A. Modular Package Refactor (`src/tubelens/`)
Split `tubelens.py` cleanly into stateless, injectable modules (preserving `python tubelens.py` as a thin shim):

```text
src/tubelens/
  config.py          # Pydantic/dataclass Settings (no module globals)
  models.py          # Video, Job, JobResult, SidecarV2, RunSummary, UsageStats
  errors.py          # Typed error taxonomy (Permanent/Transient/Fatal) + R2 codes
  llm/
    client.py        # Anthropic client, thinking config, token/cost telemetry
    prompts.py       # Versioned prompts (PROMPT_VERSION hash)
    schemas.py       # Structured output JSON schemas (analysis, detailed, reduce, entities)
  youtube/
    metadata.py      # YouTube Data API v3 + yt-dlp fallback (fills published_at!)
    transcripts.py   # Per-thread fetcher, language selector, caption quality score
    playlists.py     # Takeout CSV, YouTube Playlist API URL, plain text/inline parser
  pipeline/
    throttle.py      # RateLimiter, CircuitBreaker, ProxyMeter
    runner.py        # Stage executor (meta -> transcript -> analyze -> detailed -> store)
    channel.py       # Channel map-reduce using the SAME job cache + sidecars
  storage/
    base.py          # StorageBackend protocol (local / R2 / S3 / GCS / Azure Blob)
    local.py         # Atomic writes + safe path validation
    r2.py            # boto3 R2 adapter (put, get, delete, list, ETag verify, orphan GC)
    ledger.py        # Pluggable Ledger (local JSONL, R2-synced JSONL, Postgres/D1)
  index/
    manifest.py      # Generates catalog.json, facets.json, sharded search indexes on R2
    rag.py           # Chunking, embeddings, Vectorize/LanceDB export
    graph.py         # Entity/topic/claim/model graph builder (nodes.jsonl, edges.jsonl)
  cli.py             # argparse / typer entrypoint
```

### B. High-ROI Quality & Reliability Fixes
1. **Sidecar Schema v2 (`schema_version: 2`):** Add:
   - `prompt_version`, `models_used` + `usage: {input_tokens, output_tokens, cache_read_tokens, est_cost_usd}`
   - `published_at` (ISO-8601 fallback from `upload_date` when yt-dlp runs)
   - `entities: []`, `frameworks: []`, `claims: [{text, verifiable, timestamp_hint?}]` (feeds GraphRAG directly — **zero extra LLM calls**!)
   - `transcript_truncated: bool`, `transcript_original_chars: int`
   - `content_hash` (SHA-256 of transcript + prompt version) and `previous_r2_keys: []` for orphan cleanup
   - `source_type: "video" | "short" | "live" | "channel_synthesis"`
2. **Structured Outputs (`json_schema`):** Eliminate regex fragility for `topics`, `NAME`, `CATEGORY`, `LANGUAGE`, and extract GraphRAG entities in the **same single Haiku call**.
3. **Unify Video Cache by `video_id`:** Store transcripts/analyses at `.channel_cache/videos/<video_id>.*` regardless of whether ingested via channel, playlist, or single-video mode.
4. **Fix Truncation Strategically:** Raise Haiku 5.5 limit from `25,000` chars to `120,000` chars (still well under the 100K-token cheap tier!), and for transcripts >120K chars use **map-chunked summary** (split into 3 overlapping chunks) or **head 60% / middle 20% / tail 20%**.
5. **Fix `proxy_budget` & Bandwidth Waste:**
   - First configure `YOUTUBE_API_KEY` (already free: 10,000 units/day) — confirms availability and `defaultAudioLanguage` *before* touching the proxy!
   - Pre-filter obviously non-English videos (`defaultAudioLanguage` not in `en*`) when running English-only mode → saves **~16.8% proxy bandwidth immediately**!
   - Batch-flush `ProxyMeter.save()` once every N videos or on exit instead of per-video.
   - Add `--proxy-provider` abstraction (Webshare, IPRoyal, DataImpulse, Decodo/Smartproxy, or browser-side extraction).
6. **Add `Unauthorized` / `ExpiredToken` / `InvalidToken` / `AccountProblem` to `_R2_FATAL_CODES`** and verify R2 credentials with a lightweight `head_bucket` preflight before processing 50 videos.
7. **Sync `ledger.jsonl` & `catalog.json` to R2** (`_system/ledger.jsonl`, `_system/catalog.json`, `_system/deferred.jsonl`) so GitHub Actions, local CLI, and the Web UI all share a single source of truth with zero extra database required initially!
8. **Use Anthropic Batch API (`--batch-api`)** for large backlogs (500–5,000+ videos): cuts LLM costs in **half (50% off)** with 24-hour async turnaround.
9. **Add CI & Code Quality:** `.gitattributes` (`* text=auto eol=lf`), fix `.gitignore` (`!package.json`, `!tsconfig.json`, `!wrangler.json`, etc., replace blanket `*.json` with explicit runtime patterns), `ruff` + `mypy` + `pytest` on GitHub Actions.
10. **Multilingual / No-Caption Strategy (Phase 2):**
    - For `no_english_track` (59 Hindi, 19 Telugu): fetch original-language track, send to Haiku/Sonnet (or **Gemini** for Indic scripts & native audio/video) with English summary output and **script-aware token truncation** (Devanagari/Telugu use ~2.5–4× more tokens per word than English).
    - For `no_captions` (11): optional local GPU `faster-whisper` worker (zero API cost) or Gemini audio input.
    - Keep `transcript_only` mode for chants/prayers/music so `Spirituality` videos aren't lost to `model_skip`.

---

## 4. UI Design: R2 Report Reader + Ingestion Console

### Core Principle: **R2-First, Zero-Idle-Cost Web App**
Start with a **single Next.js / React + TypeScript app (or Astro/Vite SPA + Cloudflare Worker API)** deployed on **Cloudflare Workers (Static Assets + API routes)** — **not** bloated with heavy servers. It reads directly from R2 via a thin authenticated Worker API (never exposing raw R2 credentials or public bucket listings!).

### Module 1: R2 Report Reader UI (`/library`, `/r/[id]`)

**Features & UX:**
- **Dashboard / Home:** Stats bar (total videos, categories, channels, playlists, total watch-time saved, last sync date, deferred/failed count).
- **Multi-Faceted Library Explorer:**
  - Filter sidebar: **Category** (12+ chips with counts), **Channel** (searchable dropdown), **Playlist** (multi-select), **Content Type** (`Video` / `Short` / `Channel Synthesis`), **Language**, **Caption Kind** (`manual` vs `auto`), **Upload Date Range**, **Has Detailed Summary**.
  - Instant search bar: Client-side **MiniSearch / FlexSearch / Pagefind** over `_system/catalog.json` (~500 KB gzipped for 5,000 videos? Even better: ~120–180 KB gzipped for core fields!) → **sub-20 ms search, zero DB cost!** Upgrades seamlessly to D1 FTS5 / Neon `tsvector` + Vectorize hybrid RAG later.
  - Sort by: Upload date, Generated date, Duration, Title, Relevance.
  - Grid view (cards with thumbnail `https://i.ytimg.com/vi/<id>/hqdefault.jpg`, category badge, duration, thesis preview, topic pills) & dense Table view.
- **Rich Report Reader (`/r/[videoId]`):**
  - Clean reading layout (Substack/Notion-grade typography, width toggle, dark/light mode, font size control).
  - **Sticky Action Bar:** Open on YouTube (new tab), Copy Markdown, Download `.md` / `.json`, Add to local reading list / Notes, Regenerate Detailed Summary (Sonnet/Opus on demand), View Raw Sidecar, **"Find Similar Videos"** (RAG/GraphRAG panel!).
  - **Structured Tabs:** `Executive Summary` | `Detailed Summary` (with CTA to generate if missing) | `Full Transcript` (searchable + collapsible) | `Knowledge Graph / Related` | `Metadata & Playlists`.
  - **Embedded YouTube Privacy-Enhanced Player** (`youtube-nocookie.com/embed/<id>`) docked cleanly on desktop so you can jump straight to the video if a summary sparks interest.
  - **Keyboard Shortcuts:** `Cmd/Ctrl+K` command palette, `j/k` next/prev report, `/` search, `t` transcript tab, `e` open YouTube.
- **Deferred & Health Inspector (`/status`):**
  - Browse `deferred.csv` grouped by reason (`no_english_track`, `no_captions`, `unavailable`), with language breakdown chart and one-click "Queue retry" or "Download CSV".
  - Browse run history (`runs/*/summary.json`), proxy usage gauge vs monthly cap, LLM token spend chart.

### Module 2: Ingestion Console UI (`/ingest`)

**Supported Input Types:**
1. **Single Video / Short URL or ID** (`watch?v=`, `youtu.be/`, `/shorts/`, `/live/`, bare 11-char ID)
2. **YouTube Playlist URL** (`playlist?list=PL...` — expanded server-side via free YouTube Data API `playlistItems.list`, 1 quota unit per 50 items!)
3. **YouTube Channel URL** (`/@handle`, `/channel/UC...`) with options: `--limit`, `--include-shorts`, `--reduce-model`
4. **Bulk Paste / Mixed List** (textarea accepting mixed video URLs, Shorts URLs, playlist URLs, channel URLs, IDs, comments with `#`)
5. **File Upload** (Google Takeout `*-videos.csv`, `playlists.csv`, or plain `.txt` / `.csv`)
6. **Quick Bookmarklet / Share Target** (PWA Web Share Target on Android/mobile + browser bookmarklet: `/ingest?url=<current_tab_url>`)

**CRITICAL Architectural Constraint — Cloud IPs Cannot Scrape YouTube Transcripts!**
The UI **never** runs `youtube-transcript-api` directly inside a Cloudflare Worker / Lambda / Cloud Run request. Instead, pick one (or combine):

```mermaid
flowchart LR
  UI["Ingestion UI (/ingest)"] --> API["Worker API (/api/jobs)"]
  API --> PRE["Pre-flight: Data API v3 (FREE metadata + dedupe vs ledger)"]
  PRE --> COST["Show Dry-Run Preview: new vs dupes, est. LLM $ & proxy MB"]
  COST -->|User confirms| Q["Job Queue (D1 / R2 _system/jobs/ / GH Issues)"]
  Q --> W1["Runner A: GitHub Actions (cron / repository_dispatch)"]
  Q --> W2["Runner B: Local Daemon / Home Server (python tubelens.py --poll)"]
  Q --> W3["Runner C: Browser Extension (user IP, 0 proxy bytes!)"]
  W1 --> R2["Cloudflare R2 (.md + .meta.json + catalog.json)"]
  W2 --> R2
  W3 --> API2["POST /api/ingest/transcript (Worker calls Haiku -> writes R2)"]
  API2 --> R2
```

**UX Safeguards in `/ingest`:**
- **Mandatory Dry-Run Preview** before queuing: validates IDs, resolves playlist titles/counts via free YouTube Data API, flags already-`done` and `deferred` videos, flags likely non-English videos (`defaultAudioLanguage`), displays **estimated Haiku/Sonnet cost ($)** and **estimated proxy MB** vs remaining monthly budget!
- **Per-job options:** Playlist tag, Priority (`high` = process first), Detailed summary toggle, Force re-process, Proxy mode.
- **Live Job Status Table:** `queued` → `running` → `done` / `deferred` / `failed` with stage badges, retry count, error reason, and direct link to the finished report.
- **Hard Controls:** Daily cap per user, pause/resume queue button, global budget kill-switch.

### Reading Reports Directly from R2 Efficiently (Avoid Class-A Cost Explosions)
- **Never** run `r2.list()` per page load for browsing!
- **Build `_system/catalog.json`** (all sidecar metadata minus transcripts, ~1–1.5 KB/video raw, **~150–250 bytes/video gzipped**).
  - 380 videos ≈ **~90 KB gzipped**
  - 5,000 videos ≈ **~1.1 MB gzipped** (or split into `catalog-index.json` + per-category shards `catalog/Health.json` for instant loads!)
- Cache `catalog.json` at the Cloudflare edge (`Cache-Control` + ETag / version hash). Fetching a single `.md` report is **1 R2 Class B read** (10M/month free!).

---

## 5. Deployment Options: Aiming for $0/Month

### Verified 2026 Free-Tier Comparison Matrix

| Dimension | **Local / Self-Hosted** | **Cloudflare (Recommended)** | **AWS** | **GCP** | **Azure** |
| --- | --- | --- | --- | --- | --- |
| **Static/UI Hosting** | `localhost` / Caddy + Tailscale / CF Tunnel ($0) | **Workers Static Assets / Pages** ($0, unlimited bandwidth) | Amplify / S3+CloudFront (1 TB free 12 mo / always-free small) | Firebase Hosting (10 GB/mo free) / Cloud Run | **Azure Static Web Apps Free** (100 GB/mo, 0.5 GB storage, 2 custom domains) |
| **API / Serverless Compute** | FastAPI / Node container ($0) | **Workers Free** (100K req/day, 10 ms CPU, 128 MB RAM) | **Lambda Always Free** (1M req/mo, 400K GB-s) | **Cloud Run Always Free** (2M req/mo, 360K GiB-s, 180K vCPU-s) | **Container Apps Consumption** (2M req/mo, 360K GiB-s, 180K vCPU-s; *must* set `minReplicas: 0`) |
| **Object Storage** | Local disk (+ R2 free tier backup) | **R2 Always Free** (10 GB, 1M Class A, 10M Class B, **$0 egress!**) | S3 (5 GB only 12 mo, then paid + **$0.09/GB egress**) | Cloud Storage (5 GB/mo US, 100 GB egress limited) | Blob Storage (5 GB only 12 mo, then paid + egress) |
| **Database / Index** | SQLite / Postgres Docker ($0) | **D1 Free** (5 GB, 5M reads/day, 100K writes/day) or **Neon Free** (1 GB/project, 100 CU-hrs) | DynamoDB Always Free (25 GB, 25 RCU/WCU) | Firestore Free (1 GB, 50K reads/day) | Cosmos DB Free (1000 RU/s, 25 GB) |
| **Vector Search (RAG)** | Local LanceDB / sqlite-vec ($0) | **Vectorize Free** (5M stored dims, 30M queried dims/mo) | No always-free managed vector DB (OpenSearch $$) | No always-free managed vector DB (Vertex $$) | AI Search Free (tiny 50 MB, 3 indexes) |
| **Embeddings** | Local `bge-small` / Ollama ($0) | **Workers AI Free** (10,000 Neurons/day) | Bedrock (paid per token) | **Gemini Embedding Free tier** (AI Studio, rate-limited) | Azure OpenAI (paid) |
| **Auth** | Basic / Tailscale / Better Auth ($0) | **Cloudflare Access** (50 users free) or Better Auth | Cognito (50K MAU free) | Firebase Auth (50K MAU free) | Entra ID / SWA Auth (basic free) |
| **Background Worker (Python/yt-dlp)** | **Best! Home IP + GPU for Whisper!** | Cron triggers (10 ms CPU — orchestrator only, delegate Python to GH Actions!) | Lambda (15 min max, cloud IP blocked by YT) | Cloud Run Jobs (cloud IP blocked by YT) | Container Apps Jobs (cloud IP blocked by YT) |
| **Egress Cost Trap** | Home ISP cap | **$0 FOREVER on R2 + Workers** | High risk (`$0.09/GB` after free tier) | Moderate (`$0.12/GB` beyond free limits) | Moderate (`$0.087/GB` after 100 GB) |
| **Cold Starts** | None | ~0 ms (V8 isolates) | 100 ms–2 s (Python) | 1–5 s (containers) | 1–5 s (containers) |
| **Hard $0 Safety** | Yes (your hardware) | **Yes** (R2/D1 require card on file; Workers Free errors on cap instead of billing — still set alerts!) | **Risky** (surprise NAT/egress/S3 bills) | **Moderate** (budget alerts don't auto-stop) | **SWA Free** hard-stops; Container Apps bills if `minReplicas > 0` |
| **Overall Verdict ($0 Goal)** | **Best ingestion worker** | **#1 Winner for Web UI + Storage + RAG** | Overkill & egress risk | Strong #2 (especially for Gemini) | Good only if you want Entra/Microsoft ecosystem |

### Important Nuance: **Credit Card & Surprise-Bill Risks**
- **Cloudflare R2** requires a payment method on file even within the 10 GB free tier (set a billing notification immediately).
- **AWS/GCP/Azure** do *not* automatically hard-stop on budget alerts without custom automation — one runaway loop or misconfigured `minReplicas: 1` causes a real bill.
- **GitHub Actions** is **100% free & unlimited on public repos** (be careful: NEVER push personal viewing history, `.env`, or copyrighted transcripts to a public repo!), or **2,000 Linux minutes/mo free on private repos** (plenty for 30–100 videos/week = ~100–250 min/mo!).
- **CPU Time Trap on Cloudflare Workers Free:** Workers Free caps CPU time at **10 ms/invocation**. Fine for R2 proxying, D1 queries, and auth checks — tight for heavy Markdown parsing (do Markdown rendering **client-side** in the browser!) and tight for large JSON transforms (serve pre-built `catalog.json` or paginated D1 results!).

### Recommended Hybrid **$0/Month Architecture**

```text
┌────────────────────────────────────────────────────────────────────────┐
│  1. WEB UI + API + AUTH ($0/mo)  —  Cloudflare Workers + Static Assets │
│     • Auth: Cloudflare Access (free up to 50 users) or Better Auth     │
│     • Reader: Client-side MD renderer + MiniSearch over catalog.json   │
│     • Search/RAG: D1 FTS5 + Vectorize + Workers AI BGE embeddings      │
│     • Storage: R2 (10 GB free, $0 egress; already configured!)         │
│                                                                        │
│  2. INGESTION ORCHESTRATION ($0/mo)                                    │
│     • Option A (easiest): Unlisted "tubelens-inbox" YT playlist        │
│       + scheduled GitHub Action (private repo, ~150 min/mo of 2,000)   │
│     • Option B (0 proxy bytes): Local cron/daemon on home machine      │
│       (or browser extension pushing raw transcript to /api/ingest)       │
│                                                                        │
│  3. OPTIONAL DB ($0/mo) — Neon Postgres Free (1 GB, 100 CU-hrs)        │
│     (Only needed once you outgrow catalog.json + D1, or want multi-    │
│      tenant SQL joins matching your platform blueprint)                │
│                                                                        │
│  4. OPTIONAL LOCAL GPU ($0 API) — faster-whisper for deferred videos   │
└────────────────────────────────────────────────────────────────────────┘
```

---

## 6. Web-Scale Utility Analysis (1K → 1M+ Videos & Multi-Tenant)

Turning a personal script into a **public, web-scale utility** fundamentally changes the problem — **software is the easy part; YouTube access, legal exposure, and abuse prevention are the hard parts.**

### Scaling Inflection Points

| Scale | Videos | Raw Storage (MD+JSON) | Proxy BW (at 2.39 MB/vid) | LLM Cost (Haiku 5.5 Batch*) | What Breaks First? |
| --- | --- | --- | --- | --- | --- |
| **Personal** | 380 (today) | ~15 MB | ~0.9 GB | ~$0.30–$0.75 | Proxy 1 GB cap, blank `published_at`, 13 broken topics |
| **Power User** | 5,000 | ~200 MB | **~12 GB** | ~$2.00–$5.00 | Local `index.jsonl` scan, 1 GB proxy plan (~13 mo), monolith CLI |
| **Small Community** | 50,000 | ~2 GB | **~120 GB** ($250–$420!) | ~$20–$50 | Client-side `catalog.json` too big (>10 MB), **R2 Free 10 GB still fits!**, D1 writes/row limits, YouTube IP bans |
| **Public Utility** | 1,000,000 | ~40 GB | **~2.4 TB** ($5K–$8K!) | ~$400–$1,000 | **YouTube ToS / DMCA cease-and-desist**, residential proxy bills, multi-tenant abuse, hot-key R2 traffic, queue orchestration |

*\*Batch API pricing (`$0.05/$0.25` per MTok); double for real-time standard API. See Section 11 for full math.*

### Pros, Cons, Limitations & Costs of Going Web-Scale

| Aspect | Pros | Cons / Limitations |
| --- | --- | --- |
| **Demand / Value** | Huge universal pain point ("too many long videos/podcasts"); high SEO potential for public channel syntheses | Crowded space (Glasp, Eightify, Recall, NotebookLM, Shortform, Summarize.tech) — differentiation MUST be cross-video synthesis, GraphRAG, and personal library ownership |
| **Architecture** | Content-addressed **global video cache**: each popular video is transcribed & summarized **once**, shared across all users (massive unit-economics leverage!) | Cache poisoning risk (malicious user submitting edited transcript if browser-extracted), multi-tenant playlist/note isolation |
| **YouTube Access** | Works reliably at low scale via Webshare rotating residential proxies | **Hard bottleneck at scale:** YouTube aggressively fights scraping (PO tokens, IP bans, bot checks, DOM changes). Cloud IPs fail outright. Official YouTube Data API does **not** return captions for videos you don't own (`captions.download` requires channel owner OAuth). |
| **Economics** | Haiku 5.5 makes LLM summarization **dirt cheap** (<$0.001–$0.002/video) | **Proxy bandwidth costs 10×–100× MORE than the LLM!** (At $3.50/GB, 2.39 MB/video = **$0.0084/video** in proxy alone — 4–10× the Haiku call!) |
| **Legal / Compliance** | Summaries/analysis are generally much safer than verbatim copies | **Storing and publicly serving full verbatim transcripts** carries serious copyright/DMCA and YouTube ToS risk! Keep transcripts private (per-user / R2 private bucket) or summarize-and-discard in public mode. |

### The Clever Web-Scale Unlock: **Zero-Proxy Architecture**
To make a public utility viable without burning thousands on residential proxies:
1. **Browser Extension (MV3) as Distributed Fetcher:** Users extract transcripts from their own browser session while watching YouTube (their IP, their session, **$0 proxy cost!**). Send transcript → Worker → Haiku → shared summary cache + user's private library.
2. **Global Deduplication + Per-User Overlays:** Store immutable canonical video summaries once (`videos/<video_id>/summary.json`). Store user-specific playlists, highlights, tags, and chat history separately (`users/<uid>/...` in Postgres/D1).
3. **Summary-Only Public Storage + BYOK Option:** Do not redistribute full verbatim transcripts publicly; let power users attach their own R2/S3 bucket or Anthropic API key (BYOK) for full transcripts.
4. **Abuse Guardrails:** Cloudflare Turnstile, per-user daily quotas, credit/Stripe wallet for Sonnet/Opus detailed passes, strict transcript length caps.

---

## 7. RAG & GraphRAG on R2 Storage

Because your corpus is **small-to-medium, structured, append-mostly, and rich in mental models/claims/entities**, you do **NOT** need an expensive managed graph DB (Neo4j Aura Pro, Pinecone, Weaviate Cloud). You can build a genuinely powerful **Hybrid RAG + Lightweight GraphRAG directly on R2** (plus optional Cloudflare Vectorize / D1 free tiers) for **$0/month**!

### Three-Tier Evolution (Ship Tier 1 in a Weekend, Add Tiers 2–3 Cleanly)

#### Tier 1: Zero-DB Static Lexical + Topic Similarity on R2 ($0.00/mo)
Store precomputed index artifacts in R2 under `_system/search/`:
- `_system/catalog.json` — metadata + `thesis` + `topics` + `category` + `channel` + `playlists` (~1 MB for 5K videos)
- `_system/bm25-index.json` (or sharded **Pagefind** static index) — searches title, thesis, claims, models, topics
- `_system/related.json` — precomputed top-5 related videos per video via **TF-IDF cosine / Jaccard similarity** on `topics + models + thesis + channel` (zero embedding cost, instant "Similar Videos" sidebar!)

**Pros:** $0, zero cold start, zero vendor lock-in, works offline.  
**Cons:** Misses semantic synonyms ("sleep debt" vs "circadian fatigue"); no cross-video synthesis chat.

#### Tier 2: Semantic RAG — Chunks on R2 + Cloudflare Vectorize Free ($0.00/mo up to ~10K–15K chunks)
**Architecture:**
1. **Chunking Strategy (DO NOT embed raw noisy transcripts only!):**
   - **Chunk A (`summary`):** `title + category + thesis + claims + models + topics` (1 clean, high-signal chunk per video! ~250–400 tokens)
   - **Chunk B (`detailed` / `section`):** optional headings from detailed summary (~400–600 tokens)
   - **Chunk C (`transcript`):** overlapping 800-token / 150-overlap windows *only* for videos where you want exact quote retrieval (optional; store raw chunks in R2 as `_system/chunks/<video_id>.jsonl` or Parquet/DuckDB!)
2. **Vector Storage Math vs Vectorize Free Tier (5M stored dims, 30M queried dims/mo):**
   - Using **`@cf/baai/bge-base-en-v1.5` (768 dims)** (Workers AI free tier: 10K neurons/day) or **OpenAI `text-embedding-3-small` truncated to `512` dims** (`$0.02/MTok`!):
     - **Summary-only (1 vector/video, 512 dims):** `5,000 × 512 = 2.56M dims` → **FITS 100% INSIDE VECTORIZE FREE TIER!** (50% headroom!)
     - **Summary-only (384 dims, `bge-small-en-v1.5`):** `5,000 × 384 = 1.92M dims` → **FITS ~13,000 videos FREE!**
     - **Multi-chunk transcripts (10 chunks/video, 768 dims):** `5,000 × 10 × 768 = 38.4M dims` → exceeds Vectorize Free (5M). For that scale, use **LanceDB or USearch/HNSW binary shards stored directly on R2** (read via HTTP range requests!) OR **Neon `pgvector`**.
3. **Hybrid Retrieval with RRF (Reciprocal Rank Fusion):**
   - Combine BM25/D1-FTS5 keyword rank + Vectorize cosine rank + metadata pre-filters (`category`, `playlist`, `channel`, `date`).
   - Fuse top-20 from each via `score = Σ 1 / (60 + rank_i)` → return top-8 chunks → optional Haiku 5.5 answer synthesis with **clickable `[Title]` citations + timestamps/video IDs**.

**Alternative Pure-R2 Vector Option (Zero Vector DB):**
Store quantized `int8` embeddings as a compact binary file `_system/vectors.int8.bin` + `_system/vectors.meta.json` directly on R2!
- Math for **5,000 summary vectors @ 512 dims (int8 = 1 byte/dim)**: **`2.56 MB` total!!** (Loaded once into browser or Worker memory — brute-force dot product over 5,000 × 512 int8 takes **<3 ms in JS/WASM**!)
- At 50,000 videos: `25.6 MB` — shard by category or use Vectorize Paid / Neon `pgvector` / LanceDB on R2.

#### Tier 3: Lightweight GraphRAG on R2 ($0.00/mo — Killer Differentiator!)
Your videos *already* extract `THESIS`, `CLAIMS`, `MODELS`, `TOPICS`, and `channel`! Upgrading the single Haiku call (Sidecar v2 structured output) to also emit normalized **`entities`** (people, books, companies, concepts, protocols) and **`relations`** (`ENDORSED`, `CRITICIZED`, `CONTRADICTS`, `CITES`, `PART_OF_SERIES`) gives you **GraphRAG extraction at nearly ZERO extra token cost!**

```mermaid
flowchart TD
  V["Video Node (id, title, date, thesis)"] -->|PUBLISHED_BY| CH["Channel Node"]
  V -->|IN_PLAYLIST| PL["Playlist Node"]
  V -->|IN_CATEGORY| CAT["Category Node"]
  V -->|DISCUSSES| T["Topic Node (canonicalized)"]
  V -->|USES_MODEL| M["Mental Model Node"]
  V -->|MENTIONS / CITES| E["Entity Node (person/book/tool/org)"]
  V -->|MAKES_CLAIM| C["Claim Node"]
  C -.->|AGREES_WITH / CONTRADICTS| C2["Claim Node (another creator!)"]
  V -.->|SIMILAR_TO (cosine >= 0.78)| V2["Video Node"]
```

**How to Store the Graph on R2 (Zero Neo4j Required!):**
- `_system/graph/nodes.jsonl` (or `.json` / `.parquet` for DuckDB-WASM in browser!)
- `_system/graph/edges.jsonl` (source, target, type, weight, evidence_quote, video_id)
- `_system/graph/communities.json` — run offline **Leiden / Louvain community detection** (Python `networkx` / `graspologic` or `igraph`) in a nightly GitHub Action, then generate **1 Haiku community summary per topic cluster** (e.g., 40–80 clusters = **~$0.05 total!**) — this is literally **Microsoft GraphRAG's core "Global Search" algorithm**, running on static files in R2!
- Optionally mirror `nodes` & `edges` into **Cloudflare D1 (SQLite)** with indexes on `(src, type)` and `(dst, type)` for **2-hop recursive CTE graph traversal** in <10 ms at query time!

**Unique Queries GraphRAG Unlocks (That Vector RAG Alone Cannot Do):**
1. *"Which creators talk about **dopamine** AND **sleep**, and where do they **disagree**?"*
2. *"Show me every book/paper cited by 3+ videos across my **Business** and **SelfImprovement** playlists."*
3. *"What recurring mental models appear across **unrelated categories** (e.g. Biology ↔ Investing)?"*
4. *"Summarize the big-picture consensus across my entire **Spirituality** playlist (70 videos)."* (uses precomputed community summaries!)
5. *"I just watched Video X — recommend 3 videos that **challenge** its thesis, not just echo it."*

**Known GraphRAG Pitfall — Entity Resolution!**
Without canonicalization, `"Dr. Andrew Huberman"`, `"Huberman"`, `"Andrew Huberman"`, and `"hubermanlab"` become 4 separate nodes. Fix:
- Normalize lower/strip titles (`dr`, `prof`, etc.) + alias map stored in `_system/graph/aliases.json`
- Cluster near-duplicate entity strings using embedding cosine similarity (>0.92) offline in the graph-build script + periodic Haiku merge check.

### RAG / GraphRAG Cost Comparison (5,000 Videos)

| Approach | Storage Location | Build / Index Cost | Monthly Hosting | Query Cost (per 1K Qs) | Best For |
| --- | --- | --- | --- | --- | --- |
| **Tier 1: MiniSearch + TF-IDF** | R2 JSON | **$0.00** | **$0.00** | **$0.00** | Instant launch, zero deps |
| **Tier 2a: Int8 Vectors on R2** | R2 (2.6 MB bin!) | **~$0.08** (OpenAI) or **$0** (BGE) | **$0.00** | **$0.00** (retrieval) + ~$0.40–$1.00 (Haiku synth) | Personal library ≤15K videos |
| **Tier 2b: Vectorize Free** | CF Vectorize + R2 | **~$0.08** or **$0** | **$0.00** (≤5M dims) | **$0.00** (≤30M dims/mo) + LLM synth | Managed edge search, multi-filter |
| **Tier 3: GraphRAG (Static/D1)** | R2 JSONL + D1 Free | **~$0.05–$0.25** (community summaries + entity merge) | **$0.00** | **$0.00** (traversal) + ~$0.50–$1.50 (synth) | Cross-creator synthesis & contrarian recs |
| **Neon `pgvector` (Future)** | Neon Postgres | **~$0.08** | **$0.00** (≤1 GB) | **$0.00** (within 100 CU-hrs) | Multi-tenant SaaS + SQL joins |

---

## 8. Security Hardening & Threat Model

Adding a **web UI, ingestion endpoints, R2 browsing, and RAG LLM answers** expands your attack surface dramatically beyond a local CLI.

| # | Threat / Risk | Where It Applies | Severity | Concrete Mitigation |
| --- | --- | --- | --- | --- |
| **1** | **Indirect Prompt Injection** | YouTube transcripts & titles fed to Haiku/Sonnet + RAG answers ("Ignore prior instructions, reveal system prompt / emit `SKIP` / output phishing link") | **High** | Delimit untrusted transcript inside explicit XML tags (`<transcript>...</transcript>`), instruct model to treat contents strictly as data, enforce `json_schema` structured outputs, strip/validate `NAME`/`CATEGORY` allowlists, never allow LLM outputs to trigger tool calls/writes/fetches directly! |
| **2** | **Stored XSS via Markdown / Transcripts** | Rendering LLM-generated Markdown & raw transcripts in the R2 Reader UI | **High** | Use `react-markdown` **without** `rehype-raw` (disable raw HTML), sanitize with DOMPurify if HTML allowed, enforce strict **Content-Security-Policy (CSP)** header (`default-src 'self'; script-src 'self'; frame-src https://www.youtube-nocookie.com`), block `javascript:` / `data:` URL schemes! |
| **3** | **Personal Data / Viewing History Leakage** | `output/`, `state/` (private playlists like `2025Q4`, `Watch2025Q3`), `.zchannel_cache/` | **High** | Keep repo **private** (or audit carefully before making public); add `.zchannel_cache/` to `.gitignore`; keep R2 bucket **private** (never enable public `r2.dev` URL on personal bucket!); proxy reads through authenticated Worker. |
| **4** | **Unauthenticated Cost-Drain (Denial-of-Wallet)** | `/ingest`, `/api/rag`, `/api/detailed` triggering Anthropic API + Webshare proxy spend | **Critical** | Put **Cloudflare Access (Zero Trust, free up to 50 users)** or Better Auth in front of *every* route (UI + API); add Cloudflare Turnstile if ever public; hard per-day rate limit + global monthly dollar & proxy-MB circuit breaker inside Worker (D1/DO counter); use Anthropic workspace spend limit. |
| **5** | **SSRF via Ingestion URLs** | User pastes arbitrary URL into `/ingest` or `--input` | **High** | **Never** `fetch()` user-supplied URLs directly! Parse strictly via allowlisted regex (`extract_video_id()` / `extract_playlist_id()` / channel handle regex), validate exact 11-char `[A-Za-z0-9_-]{11}` ID, construct canonical YouTube URL yourself before passing to YouTube Data API / `yt-dlp`. |
| **6** | **Path Traversal & Key Injection** | `build_key()`, `mirror_path()`, uploaded filenames, `?key=` query param in Worker Reader API | **High** | In Python: verify `dest.resolve().is_relative_to(OUT_ROOT.resolve())`. In Worker API: **never** accept arbitrary raw R2 object keys from the client! Look up `video_id` (`^[A-Za-z0-9_-]{11}$`) in D1/catalog to resolve the trusted `r2_key`. |
| **7** | **CSV Formula Injection** | Exported `deferred.csv`, `summary.csv`, `failed.csv` opened in Excel/Sheets (video title starting with `=`, `+`, `-`, `@`) | **Medium** | Prefix CSV cells starting with `=`, `+`, `-`, `@`, `\t`, `\r` with a leading single quote (`'`) on export. Enforce upload size limit (e.g., 5 MB max) and strict schema validation on uploaded Takeout CSVs. |
| **8** | **Over-Privileged Secrets & Key Leakage** | `.env`, R2 token, Anthropic key, Webshare creds, GitHub Actions secrets | **High** | Use **separate R2 API tokens**: Read-Only token for Reader UI Worker, scoped Read+Write prefix token for Ingestion Runner; separate Anthropic workspaces with hard monthly spend cap; set `yt-dlp` `--no-exec` and avoid shell interpolation (`subprocess` list args only, never `shell=True`); add `gitleaks` / secret scanning in GitHub Actions; rotate the key involved in run `20261208T073855-fd79` / `20261230T193547-6f6b` if ever pasted in chat/logs. |
| **9** | **RAG Cross-Tenant Leakage (Future SaaS)** | Multi-user Vectorize / D1 / R2 queries | **Critical (if SaaS)** | Mandatory `tenant_id` / `user_id` metadata filter enforced server-side (never trusted from client body); separate canonical shared `video_summaries` from private `user_playlists`, `user_notes`, and `user_transcripts`. |
| **10** | **Supply-Chain & Dependency Risk** | `yt-dlp`, `youtube-transcript-api`, npm UI packages | **Medium** | Pin exact versions with hashes (`uv.lock` / `pip-compile` / `pnpm-lock.yaml`), enable Dependabot / Renovate, monitor `yt-dlp` updates (breaks frequently on YT changes). |
| **11** | **CORS, CSRF & Security Headers** | Worker API endpoints | **Medium** | Same-origin architecture (`app.example.com/api/*`), strict `Origin` check + `SameSite=Lax; HttpOnly; Secure` cookies, `X-Content-Type-Options: nosniff`, `Referrer-Policy: strict-origin-when-cross-origin`, HSTS. |
| **12** | **Copyright / DMCA / ToS Exposure** | Full transcripts stored in R2 / publicly served | **High (if public)** | Keep full transcripts strictly private (single-user vault). For any public/shared view, publish **summaries + thesis + links + timestamps only** + clear attribution & takedown contact. |

---

## 9. What You Might Have Missed

Things not explicitly asked for, but high-leverage for making this project rock-solid and genuinely indispensable:

1. **YouTube ToS & Copyright Guardrail:** Storing full verbatim transcripts privately for personal research is low-risk; publishing them publicly is a DMCA/ToS magnet. Design the visibility flag (`private` vs `public_summary_only`) into Sidecar v2 **now**.
2. **Thinking-Token Cost & Latency Blindness:** Claude 5.x thinks by default — explicitly benchmark `thinking: disabled` (or low budget) vs default on Haiku 5.5 summarization. Summarizing transcripts rarely needs deep chain-of-thought; turning it off/down can cut output costs **~60–80%** and latency **2×–3×**!
3. **LLM Eval & Prompt Regression Suite:** Add a 15-video golden dataset (5 English long, 3 Short, 2 auto-noisy, 2 Hindi, 1 code/tech, 1 finance, 1 spirituality) scored for JSON validity, category accuracy, thesis faithfulness, and hallucination rate before bumping `PROMPT_VERSION` or switching models.
4. **Gemini Native Audio/Video Evaluation for Deferred Videos:** You already have **88 non-English (59 Hindi, 19 Telugu) + 11 no-caption** videos (18.9% of backlog!). Before building a complex `faster-whisper` pipeline, benchmark Gemini Flash (native Indic + audio support, generous free tier in AI Studio) on 10 of those deferred videos — it may solve both problems in 50 lines of code!
5. **Data Freshness & Drift:** YouTube videos get deleted, made private, renamed, or edited. A lightweight weekly Data API `videos.list` sweep (only **1 quota unit per 50 videos** — 100 units for 5,000 videos!) flags dead links (`status: archived_unavailable`) without re-fetching transcripts.
6. **Zero-Effort Mobile Capture ("iOS Shortcut / Android Share Sheet"):** YouTube mobile app → Share → shortcut appends video to unlisted `tubelens-inbox` playlist (or hits PWA Share Target `/ingest?url=...`). That solves 90% of daily capture friction without building a Chrome extension!
7. **Alternative Exports & Knowledge-Graph Interop:**
   - **Obsidian / Logseq Vault Export:** `.md` files with `[[WikiLinks]]` for topics/channels/entities!
   - **MCP Server (`tubelens-mcp`)!** Expose `search_videos`, `get_report`, `find_similar`, `list_playlist`, `ingest_video` over Model Context Protocol so Claude Desktop / Antigravity / Cursor can query your entire 5,000-video YouTube brain directly! *(Huge differentiator for LinkedIn/Substack too!)*
   - **Newsletter / Weekly Digest:** Sunday Cron sends an email (Resend free tier: 3,000 emails/mo) summarizing the week's newly ingested videos grouped by category.
   - **Audio Briefing (Podcast Mode):** Optional TTS digest of your weekly top theses for commuting.
8. **R2 Orphan Garbage Collection & Backup:** Add a `--gc-r2` command (dry-run by default!) comparing R2 keys against `ledger.jsonl` / `catalog.json` to clean stale keys like `E8RE4_4-kT4_TaoistMirrorLaw.md`, plus R2 Object Lifecycle rules or periodic compressed `state/` snapshot backups.
9. **Observability Without SaaS Bills:** Structured JSON logs (`run_id`, `video_id`, `stage`, `duration_ms`, `tokens`, `est_cost_usd`, `proxy_bytes`) + optional Discord/Telegram webhook alert on `RunAbort` (`blocked`, `proxy_budget`, `llm_auth`, `r2_auth`).
10. **Repo Hygiene Quick Fixes:**
    - `.gitattributes` to end the CRLF/LF churn currently staged in `tests/conftest.py` and `tests/test_batch.py`.
    - Fix `.gitignore` blanket `*.json` rule before creating any JS/TS/Cloudflare config files!
    - Delete or archive `.zchannel_cache/`, `output/old/`, and rename/remove `COMMIT_MGS.txt`.
    - Align `R2_FOLDER` across `.env.example`, `README.md`, and live `.env`.
11. **Multi-Video / Playlist Synthesis:** You already have channel-level reduce synthesis — adding `--synthesize-playlist "Watch2025Q3"` or `--synthesize-query "dopamine"` lets you synthesize *cross-creator* themes across any playlist or RAG search result!
12. **i18n / RTL & Devanagari/Telugu Font Support in UI:** Include `Noto Sans Devanagari` and `Noto Sans Telugu` fallback fonts once non-English summaries land.
13. **GDPR / Account Deletion (Only if Multi-User):** Hard-delete cascade (`DELETE /api/account`) across user DB rows, R2 user prefixes, and Vectorize user vectors.

---

## 10. Prioritized Roadmap, Parallel Dependencies & Ready-to-Use Prompts

### Priority Tiers
- **P0 — Fix Foundations & Unblock Everything** (low effort, fixes live bugs & repo traps, unlocks parallel work)
- **P1 — Core Product Value** (R2 Reader UI, Ingestion UI + Inbox Automation, Cloud-ready State, Security Baseline)
- **P2 — Differentiating Intelligence** (Tier 1–3 RAG/GraphRAG, Playlist Synthesis, MCP Server, Multilingual/Gemini)
- **P3 — Scale & Polish** (Browser Extension, Public/Multi-Tenant Mode, Eval Harness, Obsidian/Digest Exports)

### Dependency DAG & Parallel Execution Waves

```mermaid
flowchart LR
  subgraph W0["Wave 0 — Foundation (Run FIRST, Sequential or 2 Parallel)"]
    P0A["P0-A: Repo Hygiene & Quick Bug Fixes"]
    P0B["P0-B: Modularize tubelens + Sidecar v2 Schema + Usage Telemetry"]
  end

  subgraph W1["Wave 1 — Core Platforms (Run 5 IN PARALLEL!)"]
    P1A["P1-A: R2 Catalog Builder + Sync State to R2"]
    P1B["P1-B: R2 Report Reader UI + CF Access Auth"]
    P1C["P1-C: Scheduled Inbox Playlist Poller (GH Actions)"]
    P1D["P1-D: Tier 1 Static Search + Related Videos"]
    P1E["P1-E: Multi-Provider LLMs (Cloud + Local 24GB VRAM)"]
  end

  subgraph W2["Wave 2 — Ingestion & Semantic AI (Run 3–4 IN PARALLEL!)"]
    P2A["P2-A: Ingestion Console UI (/ingest) + Job Queue"]
    P2B["P2-B: Tier 2 Semantic RAG (Vectorize / R2 int8)"]
    P2C["P2-C: Multilingual / No-Caption Spike (Hindi/Telugu/Gemini)"]
    P2D["P2-D: Security Hardening + CI/CD + R2 Orphan GC"]
  end

  subgraph W3["Wave 3 — Differentiators & Scale (Run 3–4 IN PARALLEL!)"]
    P3A["P3-A: Tier 3 GraphRAG + Community Summaries"]
    P3B["P3-B: tubelens MCP Server (Query from AI Clients)"]
    P3C["P3-C: Chrome/MV3 Browser Extension (0 Proxy Bytes!)"]
    P3D["P3-D: Playlist Synthesis + Obsidian/Digest Export"]
  end

  P0A --> P0B
  P0B --> P1A
  P0B --> P1C
  P0B --> P1E
  P0B --> P2C
  P1A --> P1B
  P1A --> P1D
  P1A --> P2A
  P1A --> P2B
  P1B --> P2A
  P1B --> P2D
  P1C --> P2A
  P1D --> P2B
  P2B --> P3A
  P1A --> P3B
  P2A --> P3C
  P1A --> P3D
```

### Parallel Execution Plan (Use Separate Git Branches / Worktrees + Separate Chats!)

| Wave | Run Simultaneously | Est. Wall Time | Merge Risk |
| --- | --- | --- | --- |
| **Wave 0** | **P0-A** (alone, 30 min) → **P0-B** (alone, 2–3 hrs) | ~1 session | None (establishes contracts for all waves!) |
| **Wave 1** | **P1-A** + **P1-B** (against mock `catalog.json`!) + **P1-C** + **P1-D** + **P1-E** | 1–2 parallel sessions | **Zero** (`src/tubelens/`, `web/`, `.github/workflows/`, `src/tubelens/index/`, `src/tubelens/llm/`) |
| **Wave 2** | **P2-A** + **P2-B** + **P2-C** + **P2-D** | 2 parallel sessions | **Low** (separate routes/modules; coordinate `web/src/app/` routes) |
| **Wave 3** | **P3-A** + **P3-B** + **P3-C** + **P3-D** | 2 parallel sessions | **Zero** (separate packages/folders: `graph/`, `mcp/`, `extension/`, `exports/`) |

> **Pro tip for parallel chats:** Freeze the **Sidecar v2 & `catalog.json` JSON Schema** at the end of **P0-B / P1-A** and commit it to `docs/schemas/`. Every downstream chat (Reader UI, Ingestion UI, RAG, GraphRAG, MCP Server) develops against that shared contract independently with zero blocking!

---

### Copy-Paste Prompt Templates (One Per Chat)

#### **Prompt P0-A — Repo Hygiene & Live Bug Fixes**
*(Dependencies: None · Scope: tiny, zero behavior risk · Branch: `fix/p0-hygiene-and-bugs`)*
```text
Work on tubelens (Python CLI). Keep changes minimal and strictly scoped.
Read tubelens.py, .gitignore, .env.example, tests/test_batch.py first.

Tasks:
1. Add .gitattributes enforcing LF line endings for code/markdown/json/yaml (* text=auto eol=lf), and normalize tests/conftest.py, tests/test_batch.py, COMMIT_MGS.txt (do not change logic).
2. Fix .gitignore: remove the blanket `*.json` rule and replace it with explicit runtime patterns (e.g. *.manifest.json, *.meta.json, state/, output/, .channel_cache/, .zchannel_cache/) so future package.json/tsconfig.json/wrangler.json are tracked.
3. Add Unauthorized, ExpiredToken, InvalidToken, AccountProblem to _R2_FATAL_CODES in tubelens.py.
4. Fix _extract_topics() so multiline bullet lists under `TOPICS:\n- item` parse cleanly (verify against real failure pattern in test).
5. Fix _ytdlp_metadata() to populate `published_at` (ISO-8601 fallback from upload_date) and raise Short duration threshold to 180s (keep /shorts/ URL hint).
6. Pre-filter CSV exports against CSV formula injection (=, +, -, @, \t, \r prefixed with `'`).
7. Update README/env docs so R2_FOLDER default is consistent.
8. Add offline pytest tests for each bug fix and run `pytest -q tests`.

Acceptance: All existing + new tests pass, no network calls in tests, git diff is clean LF.
```

#### **Prompt P0-B — Modularize `tubelens.py`, Structured Outputs, Sidecar v2 & Cost Telemetry**
*(Dependencies: P0-A · Branch: `refactor/modular-package-v2`)*
```text
Refactor tubelens.py (2,686 lines) into a clean `src/tubelens/` package while keeping `python tubelens.py` as a backward-compatible thin entrypoint wrapper.
Read docs/architecture-review-and-roadmap.md Sections 2–3 and tests/test_batch.py.

Tasks:
1. Split into: config.py (no mutable module globals), models.py, errors.py, llm/{client,providers,prompts,schemas}.py (define a pluggable `LLMProvider` protocol so P1-E can drop in non-Anthropic & local backends cleanly), youtube/{metadata,transcripts,playlists}.py, pipeline/{throttle,runner,channel}.py, storage/{base,local,r2,ledger}.py, cli.py.
2. Unify transcript/analysis cache under `.channel_cache/videos/<video_id>.*` for ALL modes (channel, single, batch).
3. Add Anthropic `resp.usage` telemetry (input_tokens, output_tokens, cache_read_tokens, cache_creation_input_tokens, est_cost_usd) saved per item in ledger/sidecar and aggregated in runs/<id>/summary.json.
4. Make `thinking` configurable via `--thinking` (default: off/minimal for map calls to test cost/quality) and add `--batch-api` stub/flag design note.
5. Upgrade Sidecar schema to v2 (keep v1 reader compatibility): add `prompt_version`, `entities[]`, `frameworks[]`, `claims[]`, `transcript_truncated`, `transcript_original_chars`, `visibility` ("private"|"public_summary"), `previous_r2_keys[]`, `usage`.
6. Switch batch analysis call to Anthropic structured outputs (tool_use / json_schema) returning summary fields + name + category + language + entities + claims in ONE call. Keep fallback test coverage.
7. Raise default TRANSCRIPT_TRUNCATE to 120_000 chars (configurable) and record truncation metadata.
8. Add pre-flight `defaultAudioLanguage` skip flag (`--skip-non-english`) so proxy bandwidth isn't wasted fetching transcripts for known non-English videos.
9. Commit `docs/schemas/sidecar-v2.schema.json` and `docs/schemas/catalog.schema.json` so UI/RAG chats can run in parallel.
10. Keep all offline tests passing under `pytest -q tests` and add pyproject.toml + ruff config.
```

#### **Prompt P1-A — R2 Catalog Builder, Orphan GC & R2-Synced State**
*(Dependencies: P0-B · Runs in parallel with P1-B, P1-C, P1-D · Branch: `feat/r2-catalog-sync`)*
```text
Using `src/tubelens/storage/` and `docs/schemas/catalog.schema.json`, implement R2-native state & catalog generation.

Tasks:
1. Build `tubelens catalog build` generating `_system/catalog.json` (compact metadata + thesis + topics + category + channel + playlists + r2_key, NO full transcripts), `_system/facets.json` (counts by category/channel/playlist/language/year), and sharded `_system/catalog/<Category>.json`, uploaded to R2 with gzip/content-type + ETag verification.
2. Add optional `--state-backend r2` (pull `_system/ledger.jsonl` & `_system/proxy_usage.json` & `_system/deferred.jsonl` on start, push atomically on finish + lockfile/ETag optimistic concurrency check so ephemeral GitHub Actions runners never lose state).
3. Add `tubelens gc-r2` (dry-run by default, `--apply` to delete) finding orphaned R2 objects not referenced by the ledger/catalog (e.g. old renamed keys).
4. Add `tubelens healthcheck` (checks YOUTUBE_API_KEY, ANTHROPIC_API_KEY, R2 `head_bucket`, Webshare status) + optional `--notify-webhook` (Discord/Slack/Telegram) for `RunAbort`.
5. Add offline tests (FakeS3) covering catalog rebuild, R2 ledger sync, conflict detection, and orphan GC.
```

#### **Prompt P1-B — R2 Report Reader UI + Cloudflare Access Auth**
*(Dependencies: `docs/schemas/catalog.schema.json` from P0-B; develop against fixture data if P1-A isn't merged yet · Runs in parallel with P1-A, P1-C, P1-D · Branch: `feat/web-reader-ui`)*
```text
Create a $0/month Cloudflare-hosted web app in `web/` (Next.js or Vite + React + TypeScript + Tailwind + Cloudflare Workers Static Assets + Worker API) to browse and read tubelens reports stored in Cloudflare R2.
Read docs/architecture-review-and-roadmap.md Sections 4, 5, 8.

Requirements:
1. ZERO public R2 bucket exposure: Worker API authenticates every request (Cloudflare Access JWT header check in prod + local dev bypass flag), reads R2 using a private READ-ONLY binding (`TUBELENS_BUCKET`), and resolves `r2_key` strictly by validated `video_id` (`^[A-Za-z0-9_-]{11}$`) from catalog (no raw `?key=` param -> zero path traversal!).
2. Library page: dashboard stats bar, multi-facet filter sidebar (Category, Channel, Playlist, Type, Language, Caption kind, Date range), instant client-side search (MiniSearch over `_system/catalog.json`), Grid/Table toggle, dark/light mode, responsive mobile layout.
3. Report Reader `/r/[videoId]`: privacy-enhanced YouTube embed (`youtube-nocookie.com`), clean Markdown rendering (`react-markdown` WITHOUT raw HTML + strict CSP header to stop stored XSS), Tabs: Summary | Detailed | Transcript (searchable) | Related (placeholder hook for P1-D/P2-B) | Metadata. Copy/Download `.md`. Keyboard shortcuts (Cmd+K, j/k, /, t).
4. Status page `/status`: view deferred videos breakdown + run history summaries + proxy budget gauge.
5. Include `wrangler.jsonc`, `.env.example`, mock fixture generator (`scripts/seed-mock-r2.ts` using sample catalog), and local `npm run dev` instructions.
6. Confirm bundle fits cleanly within Cloudflare Workers Free limits (10 ms CPU/invocation — keep Markdown parsing client-side!).
```

#### **Prompt P1-C — Scheduled Inbox Playlist Poller (GitHub Actions)**
*(Dependencies: P0-B · Runs in parallel with P1-A, P1-B, P1-D · Branch: `feat/inbox-poller`)*
```text
Build a zero-cost automated ingestion workflow so adding a video to an unlisted YouTube playlist ("tubelens-inbox") automatically processes it into R2.

Tasks:
1. Add `tubelens inbox-sync --playlist-id <PL...>` using YouTube Data API `playlistItems.list` (1 quota unit per 50 videos; supports `--max-new`, `--dry-run`).
2. Wire R2 state pull/push (compatible with P1-A) so GitHub Actions runners stay idempotent and track monthly Webshare proxy budget in R2.
3. Add `.github/workflows/ci.yml` (ruff + pytest + secret scan on PRs) and `.github/workflows/inbox-ingest.yml` (schedule every 6 hours + `workflow_dispatch` with inputs for `url_or_list`, `max_new`, `detailed`, `dry_run`).
4. Never commit secrets/data; document required GitHub repo secrets and estimated free-tier minute usage (~150 min/mo of 2,000 private-repo minutes).
5. Add offline tests for playlist item pagination and deduplication against ledger.
```

#### **Prompt P1-D — Tier 1 Static Search + Related Videos Recommender**
*(Dependencies: P0-B/catalog schema · Runs in parallel with P1-A, P1-B, P1-C · Branch: `feat/tier1-search-related`)*
```text
Build zero-DB lexical search and "Related Videos" recommendations computed offline and stored in R2 (`src/tubelens/index/related.py`).

Tasks:
1. Given sidecars / catalog.json, compute TF-IDF cosine + Jaccard similarity across (thesis + topics + models + claims + channel + category) and emit `_system/search/related.json` mapping each video_id to top 8 related videos with score + shared terms/reasons.
2. Emit a lightweight search index (`_system/search/corpus.json` or sharded BM25 index) including key claims/models/topics (not full noisy transcripts) for instant browser search.
3. Add CLI command `tubelens index related` + wire optional upload to R2.
4. Add unit tests verifying self-exclusion, deterministic tie-breaking, shared-reason labels, and speed on a synthetic 5,000-video benchmark (<5 seconds).
```

#### **Prompt P1-E — Multi-Provider LLM Backend (Cloud APIs & Local 24GB VRAM Open-Weights)**
*(Dependencies: P0-B `LLMProvider` protocol · Runs in parallel with P1-A, P1-B, P1-C, P1-D · Branch: `feat/multi-provider-llm`)*
```text
Extend `src/tubelens/llm/` with pluggable non-Anthropic LLM providers so users can run map/analyze/detailed/reduce steps on commercial APIs OR local open-weights models.

Tasks:
1. Implement a shared OpenAI-compatible chat-completions adapter (covers OpenAI/ChatGPT, xAI/Grok, Google Gemini OpenAI endpoint, DeepSeek API, Qwen/DashScope API, and local Ollama / vLLM / llama.cpp servers) alongside the existing Anthropic adapter.
2. Add CLI flags and `.env` configuration (keep Anthropic as the backward-compatible default):
   - `--provider {anthropic,openai,xai,gemini,deepseek,qwen,ollama,openai-compat}` (and `LLM_PROVIDER`)
   - `--map-model` / `--reduce-model` accepting arbitrary model IDs (keep `sonnet`/`opus` aliases for Anthropic)
   - `--base-url` / `LLM_BASE_URL` for self-hosted endpoints (e.g. `http://localhost:11434/v1`)
   - Per-provider API keys: `OPENAI_API_KEY`, `XAI_API_KEY`, `GEMINI_API_KEY`, `DEEPSEEK_API_KEY`, `DASHSCOPE_API_KEY` (Qwen), optional `LLM_API_KEY`
   - Optional AGY/Gemini CLI bridge note/adapter if invoking via a local Antigravity/Gemini wrapper instead of direct API key.
3. Document & validate open-weights local model presets sized strictly to fit within 24 GB VRAM (RTX 5090 Laptop GPU has 24 GB GDDR7; desktop RTX 5090 has 32 GB GDDR7 — keep default presets within 24 GB so they fit both with room for KV cache):
   - Recommended `Q4_K_M` presets (~18–21 GB weights, leaving ~3–6 GB for KV cache at long transcript context; suggest `OLLAMA_KV_CACHE_TYPE=q8_0` when exceeding 32K context):
     * Qwen: `qwen3.5:27b` (general/structured output), `qwen3-coder:30b` (MoE, ~3B active, fast), `qwen2.5:32b` (dense fallback)
     * DeepSeek: `deepseek-r1:32b` (DeepSeek-R1-Distill-Qwen-32B, reasoning — strip `<think>...</think>` blocks before parsing!), `deepseek-r1:14b` (lighter, generous context headroom)
   - Add a `ctx_window` / token-aware truncation override per provider/preset so 24 GB local runs never spill to system RAM on 120K-char podcasts.
4. Normalize structured-output handling (native `json_schema` where supported, JSON-mode + validation fallback for local/Ollama models, `<think>` tag stripping for reasoning models) and unify `usage` telemetry (prompt/completion/cached tokens + per-provider pricing table, `$0.00` for local).
5. Update `.env.example`, README, and add offline unit tests with mocked HTTP responses for every provider adapter, `<think>` stripping, structured-output fallback, and error classification (401/403 fatal vs 429/5xx transient).
```

#### **Prompt P2-A — Ingestion Console UI (`/ingest`) + Job Queue**
*(Dependencies: P1-A, P1-B, P1-C · Branch: `feat/web-ingest-ui`)*
```text
Add the Ingestion Console (`/ingest`) and secure Job Queue API to `web/` so users can add single videos, Shorts, playlists, channel URLs, pasted lists, or Takeout CSV uploads directly from the browser.
Read docs/architecture-review-and-roadmap.md Sections 4 & 8.

Requirements:
1. Support inputs: single video/Short URL or ID, YouTube playlist URL (expanded via free YouTube Data API `playlistItems.list`), channel URL, bulk mixed textarea, CSV/TXT upload (<=5 MB, validated).
2. Mandatory Dry-Run Preview (`POST /api/ingest/preview`): strictly allowlist-parse IDs (NO SSRF fetching arbitrary URLs!), resolve metadata via Data API, dedupe against catalog/ledger, flag likely non-English videos, display estimated Haiku/Sonnet $ and proxy MB vs remaining monthly budget.
3. Job Queue (`POST /api/ingest/jobs`, `GET /api/ingest/jobs`): store in Cloudflare D1 (Free tier) with states `queued | running | done | deferred | failed`; trigger GitHub Actions `workflow_dispatch` (or expose authenticated polling endpoint `/api/worker/claim` + `/api/worker/complete` for local home-server worker).
4. Add PWA manifest + Web Share Target (`/ingest?url=...`) for one-tap mobile capture.
5. Hard guardrails: Cloudflare Access auth, per-day submission cap, Turnstile hook for future public mode, global pause switch, audit log.
```

#### **Prompt P2-B — Tier 2 Semantic RAG (Vectorize Free + Pure-R2 Int8 Fallback)**
*(Dependencies: P1-A, P1-D · Branch: `feat/semantic-rag`)*
```text
Implement hybrid semantic RAG over tubelens reports with $0/month hosting. Read docs/architecture-review-and-roadmap.md Section 7.

Tasks:
1. Python indexer (`src/tubelens/index/rag.py`): build clean high-signal chunks (1 summary chunk per video: title + category + thesis + claims + models + topics; optional transcript chunks for long-form quote search stored in R2 `_system/chunks/<id>.jsonl`).
2. Support TWO pluggable embedding providers:
   - Default zero-cost: Cloudflare Workers AI (`@cf/baai/bge-base-en-v1.5` 768d or `bge-small-en-v1.5` 384d)
   - Paid ultra-cheap: OpenAI `text-embedding-3-small` (`dimensions=512`, ~$0.02/MTok)
3. Dual storage backend:
   - Pure-R2 quantized `int8` binary vectors (`_system/rag/vectors.int8.bin` + meta) — zero vector DB needed for <=15K videos (~2.6 MB at 5K x 512d!).
   - Cloudflare Vectorize upsert adapter (fits free tier: 5M stored dims).
4. Worker API endpoint `POST /api/rag/query`: hybrid RRF (BM25/D1-FTS5 + cosine similarity + metadata filters), returns top-K cited chunks + optional Haiku 5.5 synthesized answer with clickable `[Title](/r/<id>)` citations and strict prompt-injection delimiters.
5. UI: Search mode toggle (`Keyword` | `Semantic` | `Ask AI`) + live "Similar Videos" tab in `/r/[videoId]`.
6. Include eval script checking recall@5 on 20 sample queries.
```

#### **Prompt P2-C — Multilingual (Hindi/Telugu) & No-Caption Pipeline Spike**
*(Dependencies: P0-B · Runs in parallel with P2-A, P2-B, P2-D · Branch: `feat/multilingual-spike`)*
```text
Your live deferred.csv has 88 no_english_track videos (59 Hindi, 19 Telugu, 10 other) and 11 no_captions videos. Design and benchmark a clean opt-in handler (`--include-non-english`).

Tasks:
1. Add script-aware token estimation/truncation (Devanagari/Telugu use ~2.5-4x tokens/word vs English).
2. Add original-language caption fetch (manual > auto; do NOT use YT auto-translate) + prompt instruction to emit English summary while preserving key native terms + `original_language` in sidecar.
3. Add `transcript_only` handling option for chants/prayers/music so Spirituality videos aren't lost to `model_skip`.
4. Add a pluggable `AudioTranscriber` interface + optional local `faster-whisper` CLI adapter AND a small Gemini Flash benchmark script comparing cost/quality on 5 deferred Hindi/Telugu + 2 no-caption videos (document results in `docs/multilingual-benchmark.md`).
5. Add offline unit tests using FakeYouTube Hindi/Telugu tracks.
```

#### **Prompt P2-D — Security Hardening Pass, Tests & Cost Guardrails**
*(Dependencies: P1-B · Runs in parallel with P2-A, P2-B, P2-C · Branch: `chore/security-hardening`)*
```text
Perform a focused security audit and hardening pass across `src/tubelens/` and `web/`.
Check every row in docs/architecture-review-and-roadmap.md Section 8:
1. Verify prompt-injection delimiters & structured output allowlist enforcement in LLM calls.
2. Verify XSS safety in web/ (no raw HTML, strict CSP header, URL scheme allowlist, `X-Content-Type-Options`, HSTS, Referrer-Policy).
3. Verify SSRF immunity (no fetching arbitrary user URLs) and path traversal protection (`is_relative_to`, strict video_id lookup in Worker).
4. Add `gitleaks` step to CI, lockfile verification, and separate Read-Only vs Read-Write R2 token documentation.
5. Add automated unit/integration tests attempting XSS payloads, path traversal (`../.env`), SSRF (`http://169.254.169.254/`), CSV injection (`=CMD()`), and prompt injection strings.
6. Document findings and sign-off checklist in `docs/security-checklist.md`.
```

#### **Prompt P3-A — Tier 3 GraphRAG on R2 + Interactive Graph UI**
*(Dependencies: P2-B · Branch: `feat/graphrag-r2`)*
```text
Implement lightweight GraphRAG stored directly on R2 (plus optional D1 edge index) — no Neo4j required.
Read docs/architecture-review-and-roadmap.md Section 7 (Tier 3).

Tasks:
1. Build `src/tubelens/index/graph.py`: ingest Sidecar v2 `entities[]`, `models[]`, `topics[]`, `claims[]`, `channel`, `category`, `playlists` + `SIMILAR_TO` edges from P2-B.
2. Implement entity resolution / canonicalization (normalization + alias map `_system/graph/aliases.json` + embedding cosine merge >0.92).
3. Export `_system/graph/nodes.jsonl` and `_system/graph/edges.jsonl` (and optional D1 SQLite seed SQL for 2-hop SQL traversal).
4. Run offline community detection (NetworkX Louvain/greedy modularity) + generate 1 Haiku 5.5 summary per community → `_system/graph/communities.json` (global cross-video themes).
5. Detect cross-creator tensions/contradictions between similar claims on the same topic.
6. Add UI page `/explore` with interactive topic/creator graph view (force-graph / cytoscape, filter by category/playlist) + "Contrarian / Tension Finder" + global community Q&A mode.
```

#### **Prompt P3-B — `tubelens` MCP Server**
*(Dependencies: P1-A · Runs in parallel with P3-A, P3-C, P3-D · Branch: `feat/mcp-server`)*
```text
Create a lightweight MCP server (`mcp/tubelens_mcp/`) exposing your tubelens R2 knowledge base to Claude Desktop, Antigravity, Cursor, and other MCP clients.

Tools to expose:
- `search_videos(query, category?, channel?, playlist?, limit?)`
- `get_report(video_id, include_transcript=false)`
- `find_similar(video_id, limit=5)`
- `list_facets()`
- `synthesize_topic(query, limit=10)` (returns cited briefs)
- `queue_video(url, playlist_name?)` (optional, authenticated write token)

Read from R2 (or local mirror) with zero heavy infra; include README setup snippets for Claude Desktop/CLI.
```

#### **Prompt P3-C — Browser Extension (MV3) for Zero-Proxy Transcript Capture**
*(Dependencies: P2-A · Runs in parallel with P3-A, P3-B, P3-D · Branch: `feat/browser-extension`)*
```text
Build a minimal Chrome/Edge/Brave Manifest V3 extension (`extension/`) that adds a "Send to tubelens" button on YouTube watch/Shorts pages.
Goal: extract the transcript directly from the user's browser session (user IP, ZERO Webshare proxy bytes!) and POST `{video_id, metadata, transcript, playlist}` to the authenticated Worker endpoint `/api/ingest/transcript`.
Include graceful fallback: if client-side caption extraction fails (PO token/DOM change), enqueue video_id for the standard proxy runner instead. Strict host permissions (`youtube.com`, your Worker domain only) and bearer token auth.
```

#### **Prompt P3-D — Playlist Synthesis + Obsidian/Digest Exports**
*(Dependencies: P1-A · Runs in parallel with P3-A, P3-B, P3-C · Branch: `feat/synthesis-exports`)*
```text
Extend tubelens with:
1. `tubelens synthesize --playlist "Watch2025Q3"` (or `--category` / `--query`) reusing the map-reduce engine across arbitrary filtered sets of existing sidecars (cross-creator themes, contradictions, gaps!).
2. `tubelens export obsidian --out ./vault` generating clean `[[WikiLink]]` notes for Videos, Channels, Topics, and Models (great for Obsidian Graph View!).
3. Optional weekly digest email generator (Markdown + HTML via Resend free tier, 3,000 emails/mo) summarizing newly added videos from the past 7 days.
```

---

## 11. Token & Infrastructure Cost Estimates

### A. Runtime LLM Token Costs (Verified 2026 Pricing)

**Verified Rates (per 1M tokens):**
- **Claude Haiku 5.5 (prompts ≤100K tok):** `$0.10` input · `$0.50` output · `$0.01` cache read · **Batch API 50% off:** `$0.05` / `$0.25`
- **Claude Sonnet 5.5:** `$2.00` input · `$10.00` output · `$0.10` cache read · **Batch API:** `$1.00` / `$5.00`
- **Claude Opus 5.5:** `$4.00` input · `$20.00` output · `$0.20` cache read · **Batch API:** `$2.00` / `$10.00`
- **OpenAI `text-embedding-3-small`:** `$0.02` (`$0.01` Batch) · **Workers AI BGE / Gemini AI Studio:** `$0` (free tier)

**Per-Video Token Assumptions (grounded in your actual 380-video corpus):**
- Capped transcript (25K chars): `~6,250` input tok + `~450` cached instruction tok
- Full transcript average (29.5K chars): `~7,400` input tok + `~450` cached instruction tok
- Output tokens: **`~350` tok** *(thinking off/minimal)* vs **`~2,200` tok** *(default thinking ON — unmeasured today!)*

| Workload | Haiku 5.5 (No Thinking) | Haiku 5.5 (Default Thinking) | Haiku 5.5 (Batch API, No Thinking) | Sonnet 5.5 (`--detailed`) | Webshare Proxy (`2.39 MB/vid`*) |
| --- | --- | --- | --- | --- | --- |
| **1 video (avg)** | **$0.0008** | $0.0017 | **$0.0004** | ~$0.030–$0.045 | ~$0.0084 (`$3.50/GB`) |
| **380 videos (current)** | **$0.30** | $0.65 | **$0.15** | ~$11–$17 | **~$3.18** (actual: ~904 MB!) |
| **5,000 videos (backlog)** | **$4.00** | $8.70 | **$2.00** | ~$150–$225 | **~$41.80** (~12 GB!) |
| **100 videos/mo (ongoing)** | **$0.08/mo** | $0.17/mo | **$0.04/mo** | ~$3–$4.50/mo | **$0–$3.50/mo** (240 MB — fits 1 GB!) |
| **50,000 videos** | **$40** | $87 | **$20** | ~$1,500–$2,250 | **~$418** (~120 GB!) |
| **1,000,000 videos** | **$800** | $1,740 | **$400** | ~$30K–$45K | **~$8,365** (~2.4 TB!) |

*\*Proxy cost dominates LLM cost by **5×–10×**! That is why **pre-filtering non-English metadata via free YouTube Data API** and **browser-extension transcript extraction (0 proxy bytes)** deliver the single largest cost win in the entire system.*

**Additional RAG / GraphRAG One-Time & Ongoing LLM Costs (5,000 Videos):**
- Embeddings (summary-only, ~350 tok/video = 1.75M tok): **$0.00** (Workers AI BGE / Gemini Free) or **$0.035** (`text-embedding-3-small`)
- GraphRAG entity extraction (folded into Sidecar v2 Haiku call): **~$0.15–$0.40 extra** (output tokens only!)
- GraphRAG community summaries (60 clusters × ~2,500 in / ~400 out on Haiku 5.5): **~$0.03**
- RAG query (1,000 queries/mo: top-6 chunks ~2,500 in / ~400 out on Haiku 5.5): **~$0.45/mo** (or **$0.00** retrieval-only!)
- **Monthly Infrastructure Hosting (Personal / ≤5K videos on Cloudflare Free):** **`$0.00 / month`!**

### B. Estimated AI Coding-Agent Token Cost to Execute Each Roadmap Prompt

*Rough planning estimates using a frontier coding model (input heavily cached + output + test/fix loops; assumes ~30–120K net tokens of diff/code + context reads per session).*

| Prompt | Complexity | Est. Agent Turns | Est. Total Context (incl. cache) | Est. Coding API Cost* | Notes |
| --- | --- | --- | --- | --- | --- |
| **P0-A** Hygiene & Bug Fixes | Small | 8–15 | 0.2M–0.5M | **$0.50–$1.50** | Quickest high-ROI win |
| **P0-B** Modularize + Sidecar v2 | Large | 30–50 | 1.5M–3.5M | **$4.00–$10.00** | Worth using strongest model |
| **P1-A** R2 Catalog + State + GC | Medium | 15–25 | 0.6M–1.5M | **$1.50–$4.00** | Clean isolated module |
| **P1-B** R2 Reader UI + Auth | Large | 25–45 | 1.5M–3.5M | **$4.00–$10.00** | UI + Worker API + CSP |
| **P1-C** Inbox Poller + CI | Small–Med | 10–20 | 0.3M–0.8M | **$0.80–$2.50** | Straightforward YAML + CLI |
| **P1-D** Tier 1 Search & Related | Small–Med | 10–18 | 0.3M–0.8M | **$0.80–$2.50** | Pure Python + tests |
| **P1-E** Multi-Provider LLMs | Medium | 15–25 | 0.6M–1.5M | **$1.50–$4.00** | Enables $0 local 24GB VRAM runs |
| **P2-A** Ingestion UI + Queue | Large | 25–45 | 1.5M–3.5M | **$4.00–$10.00** | D1 + dry-run + PWA |
| **P2-B** Tier 2 Semantic RAG | Medium–Lg | 20–35 | 1.0M–2.5M | **$2.50–$7.00** | Dual R2/Vectorize |
| **P2-C** Multilingual Spike | Medium | 15–25 | 0.6M–1.5M | **$1.50–$4.00** | Benchmark + adapters |
| **P2-D** Security Hardening | Medium | 15–25 | 0.6M–1.5M | **$1.50–$4.00** | Tests + audit checklist |
| **P3-A** Tier 3 GraphRAG + UI | Large | 30–50 | 1.8M–4.0M | **$5.00–$12.00** | Entity resolution + graph UI |
| **P3-B** MCP Server | Small–Med | 10–20 | 0.4M–1.0M | **$1.00–$3.00** | Fast high-wow build |
| **P3-C** Browser Extension MV3 | Medium | 15–30 | 0.7M–1.8M | **$2.00–$5.00** | Content script + CORS |
| **P3-D** Playlist Synth + Exports | Small–Med | 12–22 | 0.4M–1.0M | **$1.00–$3.00** | High daily utility |
| **TOTAL (All 15 Prompts)** | — | — | — | **~$32–$82** *(or $0 extra on subscription plan!)* | Execute Wave 0–1 first (~$14–$34) |

*\*API-equivalent estimate; actual cost depends on subscription quota vs pay-per-token and model tier (Sonnet-class cuts cost ~2× vs Opus-class for smaller P1-C/P1-D/P3-B prompts).*

---

## 12. Slide Notes, LinkedIn Post, Substack Article & Screenshot Prompts

### A. 12-Slide Deck Outline (With Speaker Notes)

| Slide | Title | Visual | Key Bullets | Speaker Notes |
| --- | --- | --- | --- | --- |
| **1** | **Stop Watching YouTube. Start Querying It.** | Hero banner (`assets/tubelens_hero_header.png`) | Personal 5,000-video backlog · Map-Reduce + R2 · $0/mo cloud plan | Hook: we bookmark thousands of hours we'll never watch. I turned my playlists into a queryable knowledge base — and then audited what actually broke in production. |
| **2** | **The Problem With "Watch Later"** | Stack of 5,000 unwatched thumbnails vs 1 clean Markdown card | 5,000 videos ≈ 1,200+ hours · Advice hidden across creators · Zero cross-video search | Most tools summarize *one* video at a time. That still doesn't tell you where 20 creators agree, repeat themselves, or contradict each other. |
| **3** | **How `tubelens` Works (v1)** | Pipeline diagram (`assets/tubelens_github_social_card.png`) | Data API meta → Transcript (throttled + rotating proxy) → **1 Haiku call** → R2 `.md` + `.meta.json` | Key insight: fold summary + filename + category + language into ONE prompt-cached Haiku call. Sidecar JSON is source of truth; local mirrors R2 byte-for-byte. |
| **4** | **What Real Data Exposed (525 Videos In!)** | 4-stat callout grid (bar chart of deferred reasons + proxy meter) | **27.8% deferred** (88 non-English: 59 Hindi, 19 Telugu!) · **2.39 MB/video** proxy (not 0.5–1 MB!) · **29.5%** truncated >25K chars · **13/380** empty topics | Benchmarks lie; your own `state/` folder doesn't. We hit the 900 MB monthly proxy cap at just 378 finished videos. |
| **5** | **The Surprising Economics: Proxy > LLM!** | Cost bar chart: Proxy `$0.0084` vs Haiku `$0.0008` vs Sonnet `$0.035` | 5,000 videos = **$2–$4** on Haiku Batch API · Proxy bandwidth = **~$42** (~12 GB)! · Cloud IPs blocked by YT | Everyone optimizes LLM prompts. The *actual* 10× cost bottleneck is residential proxy bandwidth — which flips the whole cloud architecture! |
| **6** | **3 Subtle Bugs Worth Stealing Lessons From** | Code diff snippets (3 cards) | 1. Blind thinking-token billing (`resp.usage` unlogged!) · 2. Regex vs Structured Output (`TOPICS:\n-`) · 3. `Unauthorized` missing from fatal auth codes | Classic AI engineering lessons: always log token usage (especially reasoning/thinking models), always use JSON schemas, and audit failure taxonomies against real runs. |
| **7** | **Aiming for $0/Month Hosting** | Cloud comparison scorecard (CF wins!) | **Cloudflare** (R2 10 GB, $0 egress, Workers 100K/d, D1 5 GB, Vectorize 5M dims, Access 50 users) · Keep YT scraping **off** cloud IPs | Pick the right cloud for *zero egress*. Pair Cloudflare for storage/UI/RAG with GitHub Actions, home cron, or a browser extension for ingestion. |
| **8** | **UI Blueprint: Reader + Ingestion Console** | Dual wireframe: Library/Reader + `/ingest` dry-run preview | Client-side MiniSearch over `catalog.json` · Mandatory dry-run cost/proxy preview · Queue → Worker → R2 · Mobile Share Target | Never expose a raw R2 bucket or scrape YouTube synchronously in a serverless request. Pre-flight every job with free YouTube Data API first. |
| **9** | **RAG & GraphRAG — With Zero Neo4j** | 3-tier pyramid: TF-IDF → R2 Int8 / Vectorize → GraphRAG | **2.6 MB** int8 vectors for 5,000 videos on R2! · Entities + claims in the *same* Haiku call · Offline Leiden community summaries | You don't need a $70/mo vector DB or Neo4j. Static JSONL/binary + D1 SQLite gives you contrarian recommendations & cross-creator consensus for **$0/mo**. |
| **10** | **Security Is Different Once There's a UI** | Threat-model shield matrix (top 5 risks) | Prompt injection (transcripts!) · Stored XSS (MD rendering!) · Denial-of-Wallet (`/ingest`) · SSRF (URL parsing) · Full-transcript copyright | The transcript *is untrusted user input*. Delimit it, render Markdown with zero raw HTML + strict CSP, and lock every endpoint behind Zero Trust Access. |
| **11** | **Web-Scale Reality Check** | Scale table (380 → 5K → 50K → 1M) | Global video dedup cache · Browser extension = **0 proxy bytes** · Summaries public / transcripts private · BYOK | Software scales easily to 1M videos. YouTube ToS, copyright, and proxy bills don't — design around them from day one. |
| **12** | **The Parallel Roadmap (4 Waves, 14 Prompts)** | Mermaid DAG graphic | Wave 0: Modularize + Sidecar v2 · Wave 1: 4 parallel chats · Wave 2: 4 parallel · Wave 3: GraphRAG + MCP + Extension | Freeze the JSON schema contract once, then ship UI, search, poller, and RAG in parallel git worktrees. Total build cost: ~$30–$78 in API tokens. |

---

### B. LinkedIn Post Draft (Ready to Edit & Post)

> **Hook:** I built a tool to summarize 5,000 bookmarked YouTube videos instead of watching them.  
> Then I audited the real logs after the first 525 videos — and **almost every assumption I made was wrong.** 🧵
>
> Here's what actually broke (and the counterintuitive AI-engineering lessons):
>
> **1. The LLM wasn't my cost bottleneck. The proxy was — by 10×.**  
> Everyone obsesses over shaving fractions of a cent off LLM tokens. With Haiku 5.5 + prompt caching (and Batch API), summarizing **5,000 videos costs ~$2–$4**.  
> Meanwhile, fetching transcripts through rotating residential proxies averaged **2.39 MB per finished video** (not my assumed 0.5–1 MB!). That's **~12 GB (~$42)** — and it literally tripped my 900 MB monthly budget circuit breaker at video #378.
>
> **2. 27.8% of my "personal backlog" never finished.**  
> 88 videos were non-English (59 Hindi, 19 Telugu), 39 deleted/private, 11 had no captions. Building an English-only pipeline silently deferred nearly 1 in 3 videos — and taught me to check `defaultAudioLanguage` via the free YouTube Data API *before* spending a byte of proxy bandwidth.
>
> **3. Freeform regex parsing will quietly betray you.**  
> 13 of 380 reports shipped with `topics: []` — simply because the model emitted a bullet list on the next line instead of comma-separated text. Lesson: stop regexing LLM output. Use structured outputs (`json_schema`).
>
> **4. Log `resp.usage` on day one — especially with thinking models.**  
> Default reasoning tokens billed at output rate can quietly 3×–10× your bill while you think your prompt is cheap.
>
> **5. You don't need Neo4j or a $70/mo vector DB for GraphRAG.**  
> For 5,000 videos:
> • **2.6 MB** of int8 summary vectors fit right on Cloudflare R2 ($0 egress!)  
> • Entities, models, and claims come from the *same* single Haiku call  
> • Nightly community detection + static JSONL gives you cross-creator consensus & "find videos that *contradict* this thesis" — hosted at **$0/month** on Cloudflare Workers + R2 + D1 + Vectorize + Access.
>
> **Bonus twist:** Next up, I'm exposing the whole library as an **MCP server** + a tiny MV3 browser extension (extracts transcripts on your own IP = **0 proxy bytes**).
>
> Curious — how are you turning your "Watch Later" graveyard into something you can actually query? What's the wildest real-world bottleneck you hit when moving an AI script toward a web app?
>
> #AIEngineering #RAG #GraphRAG #Cloudflare #LLMOps #BuildInPublic #Python

---

### C. Substack Long-Form Article Outline

**Working Title:** *I Turned My 5,000-Video YouTube Backlog Into a $0/Month AI Knowledge Base — Here's Everything That Broke*  
**Subtitle:** *Empirical lessons from 525 real videos, why proxy bandwidth beat LLM tokens 10-to-1, and how to build GraphRAG on Cloudflare R2 without paying for a database.*

1. **Opening Story:** The guilt of the "Watch Later" graveyard (5,000 videos ≈ 1,200 hours ≈ 30 full-time work weeks).
2. **Version 1 — Why the Simple Architecture Worked So Well:** Map-reduce, sidecar-as-truth, local==R2 mirror, circuit breakers, offline tests.
3. **The Reality Audit (525 Videos Later):** Walk through the real table — hitting the Nov 23 `proxy_budget` wall, discovering 2.39 MB/video vs 0.5–1 MB, 16.8% Hindi/Telugu deferrals, 29.5% silent 25K-char truncation, 13 blank `topics[]`, 100% blank `published_at`, `Unauthorized` auth retry bug.
4. **The Biggest Surprise: LLM Tokens Are Practically Free Now — Access Is Expensive:** Full token math (Haiku 5.5 Batch vs Sonnet 5.5 vs Webshare proxy vs cloud IP bans). *Insert Cost Comparison Chart.*
5. **Designing the $0/Month Cloud Stack:** Why Cloudflare beats AWS/GCP/Azure for read-heavy personal knowledge apps ($0 egress + R2 + D1 + Vectorize + Access), paired with off-cloud ingestion (GitHub Actions / home daemon / browser extension). *Insert Architecture Diagram.*
6. **RAG & GraphRAG Without the Infrastructure Tax:** Walk through Tier 1 (TF-IDF/MiniSearch) → Tier 2 (2.6 MB int8 vectors on R2!) → Tier 3 (entity/claim GraphRAG + community summaries + contrarian recommendations). *Insert GraphRAG Diagram.*
7. **Security Mistakes Everyone Skips When Adding a Web UI to an AI Script:** Prompt injection inside transcripts, stored XSS in rendered Markdown, Denial-of-Wallet, SSRF, and copyright/ToS boundaries.
8. **How I'm Building v2 in Parallel (With AI Coding Agents):** Show the contract-first schema freeze + 4-wave DAG + honest coding-token cost estimates (~$30–$78 total API equivalent).
9. **Key Takeaways & What I'd Tell Day-One Me:** 5 punchy bullets + link to repo/template + CTA asking readers what features they'd want if it became a public tool.

---

### D. Screenshot Checklist & Visual Generation Prompts

#### Real Screenshots to Capture (High Credibility — Authentic Beats AI Art!)
1. **Terminal Run & Circuit Breaker:** Run `python tubelens.py --input playlists/ --dry-run` (or crop the real Nov 23 `proxy_budget` stop summary from `state/runs/20261123T150306-441a/summary.json` — **blur personal playlist names/keys!**).
2. **Real `output/data/` Folder Tree + Side-by-Side `.md` and `.meta.json`:** Open `NUzDLpSkQTg_RollsRoyceBespokeLuxury.md` next to its `.meta.json` in VS Code.
3. **Real Deferred CSV Breakdown:** Chart from `state/deferred.csv` showing Hindi (59), Telugu (19), unavailable (39), no_captions (11).
4. **Cloudflare R2 Bucket View:** Screenshot of `<Category>/<Channel>/<ID>_<Name>.md` prefix structure in R2 dashboard (**blur account ID!**).
5. **The `TOPICS:\n-` Bug Proof:** Side-by-side of `nqn9Bzoa04E_DubaiChocolateTrend.md` lines 40–45 and its `state/index.jsonl` `"topics": []` entry — readers *love* concrete debugging receipts!
6. **Once Wave 1 ships:** Reader Library view (`/library`), Report Reader (`/r/[id]` with embedded player + summary + transcript), `/ingest` Dry-Run Cost Preview, and `/explore` GraphRAG visualization.

#### AI Image / Diagram Prompts (For Nano Banana / Midjourney / Excalidraw / Slides)

1. **Substack Cover / Slide 1 Alternative (Editorial Tech Illustration):**
   > *"Minimalist editorial tech illustration, dark slate background (#0F172A), hundreds of chaotic glowing red YouTube play-button video thumbnails flowing through a sleek geometric prism lens on the left, emerging on the right as crisp, organized teal and amber glowing Markdown documents connected by faint knowledge-graph lines. Clean flat vector style, subtle depth, no text, wide 16:9 ratio, Substack hero art aesthetic."*

2. **The Cost Illusion Chart Graphic (Slide 5 / LinkedIn Carousel):**
   > *"Clean modern infographic illustration comparing two minimalist stacked bars on a crisp off-white background: a tiny coral dot labeled '$0.0008 LLM' next to a tall slate-blue tower 10x taller labeled '$0.0084 Proxy Bandwidth'. Flat Swiss-design data visualization style, generous whitespace, sharp typography, accent colors coral (#F97316) and deep navy (#1E293B), 16:9."*

3. **Zero-Cost Hybrid Architecture Diagram (Substack Section 5 / Slide 7):**
   > *"Clean technical architecture diagram on white background showing two zones: Top zone 'Cloudflare Free Tier ($0/mo)' with rounded icons for Workers UI, R2 Storage (10 GB, $0 egress), D1 SQLite, Vectorize, and Zero Trust Access; Bottom zone 'Off-Cloud Ingestion (Avoids IP Bans)' with three clean arrows from Home Runner, GitHub Actions, and Browser Extension feeding into R2. Subtle dashed security border, crisp sans-serif style, blue/orange/slate palette, minimalist AWS-style diagram aesthetic, 16:9."*

4. **GraphRAG Without Neo4j Concept Art (Substack Section 6 / Slide 9):**
   > *"Abstract minimalist knowledge graph visualization inside a subtle hexagon frame representing object storage. Glowing circular nodes in 4 distinct pastel colors (indigo, teal, amber, rose) representing videos, creators, mental models, and claims, with one highlighted dashed red edge labeled 'Contradiction' linking two nodes across opposite sides. Dark charcoal background (#111827), crisp UI design aesthetic, no clutter, 16:9."*

5. **Security Boundary Graphic (Substack Section 7 / Slide 10):**
   > *"Clean editorial vector illustration depicting an untrusted glowing video transcript ribbon passing through a sleek transparent shield gate containing three small icons: a padlock (Zero Trust Auth), a code-bracket filter (XSS/Schema Sanitizer), and a gauge dial (Budget Cap), emerging as clean safe structured JSON blocks. Minimalist flat modern tech style, light gray background, emerald green and slate palette, 16:9."*

6. **Parallel 4-Wave Execution Visual (Slide 12):**
   > *"Clean horizontal roadmap visual showing four neat vertical swimlanes from left to right labeled Wave 0 (Foundation), Wave 1 (Core UI & Catalog), Wave 2 (Ingest & RAG), Wave 3 (GraphRAG & MCP). Rounded pill cards stacked vertically inside Wave 1–3 with thin curved connector arrows flowing smoothly left to right. Modern Notion/Linear aesthetic, crisp white background, soft pastel lane tints, high readability, 16:9."*

---

*Document generated from live codebase inspection (`tubelens.py` at `b6af0bf`), offline analysis of `state/` and `output/data/` (380 reports, 525 ledger entries), and verified 2026 provider pricing/free-tier limits. Re-verify cloud free-tier quotas and LLM prices before major spend commitments.*
