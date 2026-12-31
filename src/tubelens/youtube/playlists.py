"""Playlist CSV / Takeout / text / inline input parsing and CSV sanitization."""

from __future__ import annotations

import csv
import re
import sys
from pathlib import Path

from tqdm import tqdm

from tubelens.models import Job
from tubelens.youtube.metadata import extract_video_id

CSV_FORMULA_PREFIXES: tuple[str, ...] = ("=", "+", "-", "@", "\t", "\r")


def csv_safe(value):
    """Prefix spreadsheet-formula-triggering text cells with a single quote."""
    if isinstance(value, str) and value.startswith(CSV_FORMULA_PREFIXES):
        return "'" + value
    return value


def csv_row(values) -> list:
    return [csv_safe(v) for v in values]


def merge_playlists(old: list, new: list) -> list:
    """Union of two playlist-membership lists keyed by playlist name; non-empty fields from `new` win."""
    by_name: dict[str, dict] = {}
    for p in list(old or []) + list(new or []):
        cur = by_name.setdefault(p["name"], {"name": p["name"], "id": "", "visibility": "", "added_at": ""})
        cur.update({k: v for k, v in p.items() if v})
    return list(by_name.values())


def _norm_name(s: str) -> str:
    return re.sub(r"[^a-z0-9]", "", (s or "").lower())


def load_playlist_catalog(path: Path) -> dict[str, dict]:
    """Google Takeout playlists.csv -> {normalized title: {id, title, visibility, ...}}."""
    catalog: dict[str, dict] = {}
    try:
        with path.open(newline="", encoding="utf-8-sig") as f:
            for row in csv.DictReader(f):
                title = (row.get("Playlist Title (Original)") or row.get("Playlist Title") or "").strip()
                if not title:
                    continue
                catalog[_norm_name(title)] = {
                    "id": (row.get("Playlist ID") or "").strip(),
                    "title": title,
                    "visibility": (row.get("Playlist Visibility") or "").strip(),
                    "created": (row.get("Playlist Create Timestamp") or "").strip(),
                    "updated": (row.get("Playlist Update Timestamp") or "").strip(),
                }
    except OSError as e:
        tqdm.write(f"[input] could not read {path} ({e}); using filenames as playlist names")
    return catalog


def _playlist_entry(name: str, catalog: dict, added_at: str = "") -> dict:
    info = catalog.get(_norm_name(name), {})
    return {
        "name": info.get("title") or name,
        "id": info.get("id", ""),
        "visibility": info.get("visibility", ""),
        "added_at": added_at,
    }


def _add_job(jobs: dict[str, Job], video_id: str, short_hint: bool, playlists: list) -> None:
    job = jobs.get(video_id)
    if job is None:
        jobs[video_id] = Job(video_id, short_hint, merge_playlists([], playlists))
    else:
        job.is_short_hint = job.is_short_hint or short_hint
        job.playlists = merge_playlists(job.playlists, playlists)


def _read_text_tokens(text: str, jobs: dict, bad: list, playlists: list) -> None:
    for line in text.splitlines():
        line = re.sub(r"(^|\s)#.*$", "", line).strip()
        for tok in re.split(r"[,\s;]+", line):
            if not tok:
                continue
            m = extract_video_id(tok)
            if m:
                _add_job(jobs, m[0], m[1], playlists)
            else:
                bad.append(tok)


def _read_csv_input(path: Path, catalog: dict, jobs: dict, bad: list, default_playlist: str) -> None:
    pname = re.sub(r"-videos$", "", path.stem, flags=re.I) if path.stem.lower().endswith("-videos") else default_playlist
    with path.open(newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        cols = {(c or "").strip().lower(): c for c in (reader.fieldnames or [])}
        id_col = next((cols[k] for k in ("video id", "video_id", "videoid", "id") if k in cols), None)
        if id_col is None:
            f.seek(0)
            _read_text_tokens(f.read(), jobs, bad, [_playlist_entry(pname, catalog)] if pname else [])
            return
        ts_col = next((cols[k] for k in cols if "timestamp" in k), None)
        pl_col = cols.get("playlists")
        for row in reader:
            tok = (row.get(id_col) or "").strip()
            if len(tok) > 1 and tok[0] == "'" and tok[1] in CSV_FORMULA_PREFIXES:
                tok = tok[1:]
            if not tok:
                continue
            m = extract_video_id(tok)
            if not m:
                bad.append(tok)
                continue
            pls = [_playlist_entry(pname, catalog, (row.get(ts_col) or "").strip() if ts_col else "")] if pname else []
            if pl_col:
                pls += [_playlist_entry(n.strip(), catalog) for n in (row.get(pl_col) or "").split("|") if n.strip()]
            _add_job(jobs, m[0], m[1], pls)


def read_inputs(
    source: str,
    *,
    catalog_path: str = "",
    only: str = "",
    default_playlist: str = "",
) -> tuple[dict[str, Job], list[str]]:
    """Turn a directory of playlist CSVs, a CSV, a text file, or inline list into {video_id: Job}."""
    jobs: dict[str, Job] = {}
    bad: list[str] = []
    p = Path(source)
    wanted = {_norm_name(x) for x in only.split(",") if x.strip()}

    if p.is_dir() or (p.is_file() and p.suffix.lower() == ".csv"):
        base = p if p.is_dir() else p.parent
        cat_file = Path(catalog_path) if catalog_path else base / "playlists.csv"
        catalog = load_playlist_catalog(cat_file) if cat_file.exists() else {}
        files = sorted(p.glob("*-videos.csv"), key=lambda x: x.name.lower()) if p.is_dir() else [p]
        if not files:
            sys.exit(f"No '*-videos.csv' files found in {p}")
        matched: set[str] = set()
        for fp in files:
            pname = re.sub(r"-videos$", "", fp.stem, flags=re.I)
            if wanted and fp.stem.lower().endswith("-videos"):
                n = _norm_name(_playlist_entry(pname, catalog)["name"])
                if n not in wanted and _norm_name(pname) not in wanted:
                    continue
                matched |= {n, _norm_name(pname)} & wanted
            _read_csv_input(fp, catalog, jobs, bad, default_playlist)
        if wanted - matched:
            tqdm.write(f"[input] --only-playlists: no playlist file matched: {', '.join(sorted(wanted - matched))}")
        return jobs, bad

    pls = [{"name": default_playlist, "id": "", "visibility": "", "added_at": ""}] if default_playlist else []
    if p.is_file():
        _read_text_tokens(p.read_text(encoding="utf-8-sig"), jobs, bad, pls)
    else:
        _read_text_tokens(source, jobs, bad, pls)
    return jobs, bad


def looks_like_batch(arg: str) -> bool:
    """Positional arg that should run in batch mode (existing file/dir or comma list)."""
    if not arg:
        return False
    if Path(arg).exists():
        return True
    parts = [t for t in re.split(r"[,\s]+", arg.strip()) if t]
    return len(parts) > 1 and any(extract_video_id(t) for t in parts)
