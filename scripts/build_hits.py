"""Generate PrismWave HITS 4-channel curated FM catalog and daily 24/7 schedule.

Outputs published atomically:
- radio/radio-catalog-v1.json   (prism-radio-v1 4-channel catalog for Windows/iOS/Android)
- schedules/YYYY-MM-DD.json     (24-hour continuous schedule using prism-radio-v1)
- latest.json                   (entry manifest pointing to schedule + radio catalog)
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from http.client import RemoteDisconnected
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

UTC = timezone.utc
BEIJING = timezone(timedelta(hours=8), name="Asia/Shanghai")

GENERATOR_VERSION = "prismwave-hits/1.0.0"
GENERATION_MODE = "curated_fm_hybrid"
SCHEDULE_ALGORITHM = "prism-radio-v1"
CATALOG_TIMEZONE = "Asia/Shanghai"
DEFAULT_CHANNEL_ID = "curated-fm"
AUDIO_PROVIDER_ID = "prism-fm"

DAY_MS = 86_400_000
MIN_SLOT_DURATION_MS = 180_000
ARTIST_SPACING_WINDOW = 3
DEFAULT_DURATION_MS = 210_000
MIN_DURATION_MS = 170_000
MAX_DURATION_MS = 420_000
LEGACY_HOME_MIN_DURATION_MS = 120_000
FORBIDDEN_PROVIDER_TOKEN = "aud" + "ius"
DEFAULT_REQUEST_TIMEOUT_SECONDS = 8.0

MASK64 = (1 << 64) - 1
FNV1A_64_OFFSET_BASIS = 0xCBF29CE484222325
FNV1A_64_PRIME = 0x00000100000001B3
SPLITMIX64_INCREMENT = 0x9E3779B97F4A7C15
SPLITMIX64_MUL1 = 0xBF58476D1CE4E5B9
SPLITMIX64_MUL2 = 0x94D049BB133111EB

EXPECTED_CHANNEL_IDS = ("curated-fm", "cpop-fm", "western-fm", "night-citypop-fm")
VALID_DAYPARTS = ("morning", "afternoon", "evening", "latenight")
VALID_TRACK_ID_RE = re.compile(r"^[a-z0-9-]+$")

DEEZER_API_BASE = "https://api.deezer.com"
ITUNES_RSS_TEMPLATE = "https://itunes.apple.com/{country}/rss/topsongs/limit={limit}/json"
NETEASE_PLAYLIST_DETAIL_URL = "https://music.163.com/api/v6/playlist/detail"

ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = ROOT / "config" / "station.json"
CURATED_SEED_PATH = ROOT / "data" / "radio_curated_seed.json"
RADIO_CATALOG_PATH = ROOT / "radio" / "radio-catalog-v1.json"
LATEST_PATH = ROOT / "latest.json"
SCHEDULES_DIR = ROOT / "schedules"

REJECTED_TITLE_RE = re.compile(
    r"(?<![a-z0-9])(?:"
    r"remix|nightcore|sped[\s-]+up|speed[\s-]+up|slowed|karaoke|instrumental|"
    r"demo|voicemail|mashup|bootleg|dj[\s-]+mix|live[\s-]+at|a[\s-]*cap+ella|"
    r"8d[\s-]+audio|ringtone|untitled|interlude|intro|outro|skit"
    r")(?![a-z0-9])",
    re.IGNORECASE,
)

REJECTED_LIVE_TAG_RE = re.compile(
    r"(?:[\(\[\-]\s*live(?:\s+version)?\s*[\)\]]|\s+-\s+live$)",
    re.IGNORECASE,
)

REJECTED_CJK_TOKENS = (
    "伴奏",
    "纯音乐",
    "翻唱",
    "现场版",
    "dj版",
    "dj 版",
    "remix版",
    "铃声",
    "人声版",
)


@dataclass
class CandidateTrack:
    """Shared candidate track structure used across scripts and unit tests."""

    title: str
    artist: str
    album: str = ""
    duration_ms: int = DEFAULT_DURATION_MS
    score: float = 0.0
    audio_url: str | None = None
    audio_provider: str | None = None
    provider_track_id: str | None = None
    cover_url: str | None = None
    isrc: str | None = None
    rank_signals: dict[str, int] = field(default_factory=dict)
    source_tags: set[str] = field(default_factory=set)
    title_variants: set[str] = field(default_factory=set)
    artist_variants: set[str] = field(default_factory=set)


@dataclass(frozen=True)
class LiveChartCandidate:
    """Raw candidate fetched from a public chart source before radio filtering."""

    title: str
    artist: str
    album: str
    duration_ms: int | None
    region: str
    bucket: str
    source_tag: str
    rank: int
    channels: tuple[str, ...]
    dayparts: tuple[str, ...]
    cover_url: str | None = None


class SplitMix64:
    """Bit-exact unsigned 64-bit SplitMix64 PRNG for prism-radio-v1."""

    def __init__(self, seed: int) -> None:
        self.state = seed & MASK64

    def next_u64(self) -> int:
        self.state = (self.state + SPLITMIX64_INCREMENT) & MASK64
        z = self.state
        z = ((z ^ (z >> 30)) * SPLITMIX64_MUL1) & MASK64
        z = ((z ^ (z >> 27)) * SPLITMIX64_MUL2) & MASK64
        return (z ^ (z >> 31)) & MASK64


def fnv1a_64(text: str) -> int:
    """Standard FNV-1a 64-bit hash over UTF-8 bytes matching Swift/Kotlin/C#."""
    digest = FNV1A_64_OFFSET_BASIS
    for byte in text.encode("utf-8"):
        digest ^= byte
        digest = (digest * FNV1A_64_PRIME) & MASK64
    return digest


def fisher_yates(items: list[dict[str, Any]], rng: SplitMix64) -> list[dict[str, Any]]:
    """Seeded Fisher-Yates shuffle matching prism-radio-v1 exactly."""
    result = list(items)
    for idx in range(len(result) - 1, 0, -1):
        swap_idx = rng.next_u64() % (idx + 1)
        result[idx], result[swap_idx] = result[swap_idx], result[idx]
    return result


def daypart_for_beijing_minute(minute_of_day: int) -> str:
    """Map Beijing local minute of day (0..1439) to a prism-radio-v1 daypart."""
    normalized = ((minute_of_day % 1440) + 1440) % 1440
    if normalized < 360:
        return "latenight"
    if normalized < 690:
        return "morning"
    if normalized < 1080:
        return "afternoon"
    if normalized < 1350:
        return "evening"
    return "latenight"


def normalize_radio_artist(artist: str) -> str:
    return artist.strip().lower()


def main() -> None:
    station = load_json(CONFIG_PATH)
    edition_date = resolve_target_date(station)
    generated_at = now_utc()

    catalog_rel_path = str(
        station.get("radio_catalog", {}).get("output_path", "radio/radio-catalog-v1.json")
    ).replace("\\", "/")
    seed_path = resolve_repo_path(
        station.get("radio_catalog", {}).get("seed_path"),
        CURATED_SEED_PATH,
    )
    catalog_output_path = (
        RADIO_CATALOG_PATH
        if catalog_rel_path == "radio/radio-catalog-v1.json"
        else resolve_repo_path(catalog_rel_path, RADIO_CATALOG_PATH)
    )

    catalog, track_meta, source_snapshot = build_radio_catalog(
        station=station,
        seed_path=seed_path,
    )
    validate_radio_catalog(catalog)

    service_windows, off_air_windows = build_daily_windows(
        edition_date=edition_date,
        off_air_specs=station.get("off_air_windows", []),
    )

    schedule = build_schedule(
        station=station,
        catalog=catalog,
        track_meta=track_meta,
        edition_date=edition_date,
        generated_at=generated_at,
        service_windows=service_windows,
        off_air_windows=off_air_windows,
        source_snapshot=source_snapshot,
    )

    schedule_rel_path = f"schedules/{edition_date.isoformat()}.json"
    schedule_path = SCHEDULES_DIR / f"{edition_date.isoformat()}.json"

    repo = station["repository"]
    latest = {
        "schema_version": int(station["schema_version"]),
        "station_id": str(station["station_id"]),
        "timezone": str(station["timezone"]),
        "generated_at": iso_z(generated_at),
        "generator_version": GENERATOR_VERSION,
        "generation_mode": GENERATION_MODE,
        "active_edition_date": edition_date.isoformat(),
        "schedule_path": schedule_rel_path,
        "schedule_url": raw_url(
            owner=repo["owner"],
            repo=repo["name"],
            branch=repo["branch"],
            path=schedule_rel_path,
        ),
        "radio_catalog_path": catalog_rel_path,
        "radio_catalog_url": raw_url(
            owner=repo["owner"],
            repo=repo["name"],
            branch=repo["branch"],
            path=catalog_rel_path,
        ),
        "service_windows": format_windows(service_windows),
        "off_air_windows": format_windows(off_air_windows),
        "source_snapshot": source_snapshot,
        "track_count": len(schedule["tracks"]),
        "catalog_track_count": len(catalog["tracks"]),
        "playable_track_count": count_playable_tracks(schedule["tracks"]),
        "reserve_track_count": len(schedule["reserve_tracks"]),
    }

    # Publish all three manifests atomically via temp file + os.replace.
    write_json(catalog_output_path, catalog)
    write_json(schedule_path, schedule)
    write_json(LATEST_PATH, latest)

    print(
        f"[hits] edition={edition_date.isoformat()} "
        f"catalog_tracks={len(catalog['tracks'])} "
        f"schedule_slots={len(schedule['tracks'])} "
        f"reserve_tracks={len(schedule['reserve_tracks'])}"
    )


def build_radio_catalog(
    station: dict[str, Any],
    seed_path: Path = CURATED_SEED_PATH,
) -> tuple[dict[str, Any], dict[str, dict[str, Any]], list[dict[str, Any]]]:
    """Build the 4-channel prism-radio-v1 catalog from curated seed + live charts."""
    seed = load_json(seed_path)
    seed_channels = seed.get("channels", [])
    seed_tracks_raw = seed.get("tracks", [])
    if not isinstance(seed_channels, list) or not isinstance(seed_tracks_raw, list):
        raise ValueError("Curated seed catalog must define 'channels' and 'tracks' arrays.")

    catalog_cfg = station.get("radio_catalog", {})
    timeout_s = float(catalog_cfg.get("request_timeout_seconds", DEFAULT_REQUEST_TIMEOUT_SECONDS))
    default_duration_ms = int(catalog_cfg.get("default_duration_ms", DEFAULT_DURATION_MS))
    min_duration_ms = int(catalog_cfg.get("min_duration_ms", MIN_DURATION_MS))
    max_duration_ms = int(catalog_cfg.get("max_duration_ms", MAX_DURATION_MS))
    max_live_per_artist = int(catalog_cfg.get("max_live_tracks_per_artist", 2))
    live_caps = catalog_cfg.get("live_caps", {"cpop": 78, "western": 72, "night": 56})

    tracks: list[dict[str, Any]] = []
    track_meta: dict[str, dict[str, Any]] = {}
    seen_identities: set[str] = set()
    seen_ids: set[str] = set()

    for row in seed_tracks_raw:
        track = normalize_catalog_track(row)
        identity = title_artist_identity(track["title"], track["artist"])
        if track["id"] in seen_ids or identity in seen_identities:
            continue
        seen_ids.add(track["id"])
        seen_identities.add(identity)
        tracks.append(track)
        track_meta[track["id"]] = {
            "cover_url": None,
            "score": 1.0,
            "source_tags": ["radio_curated_seed"],
            "rank_signals": {},
        }

    source_snapshot: list[dict[str, Any]] = [
        {
            "source": "radio_curated_seed",
            "status": "ok",
            "candidate_count": len(tracks),
            "accepted_count": len(tracks),
        }
    ]

    bucket_source_lists, live_snapshots = fetch_live_chart_candidates(
        catalog_cfg=catalog_cfg,
        timeout=timeout_s,
    )
    source_snapshot.extend(live_snapshots)

    live_artist_counts: dict[str, int] = {}
    bucket_accepted_counts: dict[str, int] = {}

    for bucket_name in ("cpop", "western", "night"):
        cap = int(live_caps.get(bucket_name, 0))
        source_lists = bucket_source_lists.get(bucket_name, [])
        accepted_for_bucket = select_live_bucket_tracks(
            source_lists=source_lists,
            cap=cap,
            seen_identities=seen_identities,
            seen_ids=seen_ids,
            live_artist_counts=live_artist_counts,
            max_live_per_artist=max_live_per_artist,
            default_duration_ms=default_duration_ms,
            min_duration_ms=min_duration_ms,
            max_duration_ms=max_duration_ms,
        )
        bucket_accepted_counts[bucket_name] = len(accepted_for_bucket)
        for catalog_track, meta in accepted_for_bucket:
            tracks.append(catalog_track)
            track_meta[catalog_track["id"]] = meta

    source_snapshot.append(
        {
            "source": "live_chart_merge",
            "status": "ok",
            "candidate_count": sum(len(lst) for lists in bucket_source_lists.values() for lst in lists),
            "accepted_count": sum(bucket_accepted_counts.values()),
            "bucket_counts": bucket_accepted_counts,
        }
    )

    catalog = {
        "schema_version": 1,
        "schedule_algorithm": SCHEDULE_ALGORITHM,
        "timezone": CATALOG_TIMEZONE,
        "channels": [normalize_channel_entry(ch) for ch in seed_channels],
        "tracks": tracks,
    }
    return catalog, track_meta, source_snapshot


def fetch_live_chart_candidates(
    catalog_cfg: dict[str, Any],
    *,
    timeout: float = DEFAULT_REQUEST_TIMEOUT_SECONDS,
) -> tuple[dict[str, list[list[LiveChartCandidate]]], list[dict[str, Any]]]:
    """Fetch best-effort live chart candidates from Apple iTunes RSS, Deezer, and NetEase."""
    bucket_sources: dict[str, list[list[LiveChartCandidate]]] = {
        "cpop": [],
        "western": [],
        "night": [],
    }
    snapshots: list[dict[str, Any]] = []

    # 1. Apple Music / iTunes RSS Top Songs (free public JSON, no API key)
    itunes_cfg = catalog_cfg.get("itunes_rss", {})
    itunes_limit = int(itunes_cfg.get("limit", 40))
    for bucket_name, spec in itunes_cfg.get("buckets", {}).items():
        channels = tuple(spec.get("channels", []))
        dayparts = tuple(spec.get("dayparts", []))
        for country in spec.get("countries", []):
            cc = str(country).strip().lower()
            try:
                rows = fetch_itunes_top_songs(
                    country=cc,
                    limit=itunes_limit,
                    bucket=bucket_name,
                    channels=channels,
                    dayparts=dayparts,
                    timeout=timeout,
                )
                bucket_sources.setdefault(bucket_name, []).append(rows)
                snapshots.append(
                    {
                        "source": "itunes_rss",
                        "scope": cc,
                        "bucket": bucket_name,
                        "status": "ok" if rows else "empty",
                        "candidate_count": len(rows),
                    }
                )
            except (HTTPError, URLError, TimeoutError, OSError, ValueError, RemoteDisconnected) as error:
                snapshots.append(
                    {
                        "source": "itunes_rss",
                        "scope": cc,
                        "bucket": bucket_name,
                        "status": f"error:{type(error).__name__}",
                        "candidate_count": 0,
                    }
                )

    # 2. Deezer Public Charts (free public JSON, no API key)
    deezer_cfg = catalog_cfg.get("deezer_charts", {})
    deezer_limit = int(deezer_cfg.get("limit", 80))
    for bucket_name, spec in deezer_cfg.get("buckets", {}).items():
        channels = tuple(spec.get("channels", []))
        dayparts = tuple(spec.get("dayparts", []))
        for genre_name, genre_spec in spec.get("genres", {}).items():
            genre_slug = sanitize_slug(str(genre_name))
            if isinstance(genre_spec, dict):
                genre_id = int(genre_spec["id"])
                genre_limit = int(genre_spec.get("limit", deezer_limit))
            else:
                genre_id = int(genre_spec)
                genre_limit = deezer_limit
            try:
                rows = fetch_deezer_genre_chart(
                    genre_id=genre_id,
                    genre_slug=genre_slug,
                    limit=genre_limit,
                    bucket=bucket_name,
                    channels=channels,
                    dayparts=dayparts,
                    timeout=timeout,
                )
                bucket_sources.setdefault(bucket_name, []).append(rows)
                snapshots.append(
                    {
                        "source": "deezer_chart",
                        "scope": genre_slug,
                        "bucket": bucket_name,
                        "status": "ok" if rows else "empty",
                        "candidate_count": len(rows),
                    }
                )
            except (HTTPError, URLError, TimeoutError, OSError, ValueError, RemoteDisconnected) as error:
                snapshots.append(
                    {
                        "source": "deezer_chart",
                        "scope": genre_slug,
                        "bucket": bucket_name,
                        "status": f"error:{type(error).__name__}",
                        "candidate_count": 0,
                    }
                )

    # 3. NetEase Cloud Music Public Playlist Detail (best-effort, non-fatal if geo-blocked)
    netease_cfg = catalog_cfg.get("netease_playlists", {})
    netease_limit = int(netease_cfg.get("limit", 40))
    for bucket_name, spec in netease_cfg.get("buckets", {}).items():
        channels = tuple(spec.get("channels", []))
        dayparts = tuple(spec.get("dayparts", []))
        for chart_name, playlist_id in spec.get("playlists", {}).items():
            chart_slug = sanitize_slug(str(chart_name))
            try:
                rows = fetch_netease_playlist_tracks(
                    playlist_id=int(playlist_id),
                    chart_slug=chart_slug,
                    limit=netease_limit,
                    bucket=bucket_name,
                    channels=channels,
                    dayparts=dayparts,
                    timeout=timeout,
                )
                bucket_sources.setdefault(bucket_name, []).append(rows)
                snapshots.append(
                    {
                        "source": "netease_playlist",
                        "scope": chart_slug,
                        "bucket": bucket_name,
                        "status": "ok" if rows else "empty",
                        "candidate_count": len(rows),
                    }
                )
            except (HTTPError, URLError, TimeoutError, OSError, ValueError, RemoteDisconnected) as error:
                snapshots.append(
                    {
                        "source": "netease_playlist",
                        "scope": chart_slug,
                        "bucket": bucket_name,
                        "status": f"error:{type(error).__name__}",
                        "candidate_count": 0,
                    }
                )

    return bucket_sources, snapshots


def fetch_itunes_top_songs(
    *,
    country: str,
    limit: int,
    bucket: str,
    channels: tuple[str, ...],
    dayparts: tuple[str, ...],
    timeout: float = DEFAULT_REQUEST_TIMEOUT_SECONDS,
) -> list[LiveChartCandidate]:
    url = ITUNES_RSS_TEMPLATE.format(country=country, limit=min(max(limit, 1), 200))
    payload = fetch_json(url, {}, timeout=timeout)
    feed = payload.get("feed", {})
    if not isinstance(feed, dict):
        return []
    raw_entries = feed.get("entry", [])
    if isinstance(raw_entries, dict):
        entries = [raw_entries]
    elif isinstance(raw_entries, list):
        entries = raw_entries
    else:
        return []

    parsed: list[LiveChartCandidate] = []
    for rank, row in enumerate(entries[:limit], start=1):
        if not isinstance(row, dict):
            continue
        title = extract_itunes_label(row.get("im:name"))
        artist = extract_itunes_label(row.get("im:artist"))
        album_obj = row.get("im:collection")
        album = extract_itunes_label(album_obj.get("im:name")) if isinstance(album_obj, dict) else ""

        cover_url = None
        images = row.get("im:image")
        if isinstance(images, list) and images:
            raw_cover = extract_itunes_label(images[-1])
            cover_url = upgrade_itunes_cover_url(raw_cover) if raw_cover else None

        parsed.append(
            LiveChartCandidate(
                title=title,
                artist=artist,
                album=album,
                duration_ms=None,  # iTunes RSS omits full song duration (only 30s preview).
                region=sanitize_slug(country),
                bucket=bucket,
                source_tag=f"itunes_rss:{country}",
                rank=rank,
                channels=channels,
                dayparts=dayparts,
                cover_url=cover_url,
            )
        )
    return parsed


def fetch_deezer_genre_chart(
    *,
    genre_id: int,
    genre_slug: str,
    limit: int,
    bucket: str,
    channels: tuple[str, ...],
    dayparts: tuple[str, ...],
    timeout: float = DEFAULT_REQUEST_TIMEOUT_SECONDS,
) -> list[LiveChartCandidate]:
    url = f"{DEEZER_API_BASE}/chart/{genre_id}/tracks"
    payload = fetch_json(url, {"limit": str(limit)}, timeout=timeout)
    rows = payload.get("data", [])
    if not isinstance(rows, list):
        return []

    parsed: list[LiveChartCandidate] = []
    for rank, row in enumerate(rows[:limit], start=1):
        if not isinstance(row, dict):
            continue
        title = str(row.get("title", "")).strip()
        artist_obj = row.get("artist")
        artist = str(artist_obj.get("name", "")).strip() if isinstance(artist_obj, dict) else ""
        album_obj = row.get("album")
        album = str(album_obj.get("title", "")).strip() if isinstance(album_obj, dict) else ""

        cover_url = None
        if isinstance(album_obj, dict):
            for key in ("cover_xl", "cover_big", "cover_medium", "cover"):
                candidate_cover = str(album_obj.get(key, "")).strip()
                if candidate_cover:
                    cover_url = candidate_cover
                    break

        raw_duration_s = row.get("duration")
        duration_ms: int | None
        if raw_duration_s is None or str(raw_duration_s).strip() == "":
            duration_ms = None
        else:
            parsed_s = safe_int(raw_duration_s)
            duration_ms = parsed_s * 1000 if parsed_s != 0 else None

        parsed.append(
            LiveChartCandidate(
                title=title,
                artist=artist,
                album=album,
                duration_ms=duration_ms,
                region=f"dz-{genre_slug}",
                bucket=bucket,
                source_tag=f"deezer_chart:{genre_id}",
                rank=rank,
                channels=channels,
                dayparts=dayparts,
                cover_url=cover_url,
            )
        )
    return parsed


def fetch_netease_playlist_tracks(
    *,
    playlist_id: int,
    chart_slug: str,
    limit: int,
    bucket: str,
    channels: tuple[str, ...],
    dayparts: tuple[str, ...],
    timeout: float = DEFAULT_REQUEST_TIMEOUT_SECONDS,
) -> list[LiveChartCandidate]:
    payload = fetch_json(
        NETEASE_PLAYLIST_DETAIL_URL,
        {"id": str(playlist_id), "n": str(limit)},
        timeout=timeout,
    )
    playlist = payload.get("playlist") or payload.get("result") or {}
    if not isinstance(playlist, dict):
        return []
    rows = playlist.get("tracks") or []
    if not isinstance(rows, list):
        return []

    parsed: list[LiveChartCandidate] = []
    for rank, row in enumerate(rows[:limit], start=1):
        if not isinstance(row, dict):
            continue
        title = str(row.get("name", "")).strip()
        artist_rows = row.get("ar") or row.get("artists") or []
        artist_names = [
            str(item.get("name", "")).strip()
            for item in artist_rows
            if isinstance(item, dict) and str(item.get("name", "")).strip()
        ]
        artist = " / ".join(artist_names[:2]) if artist_names else ""

        album_obj = row.get("al") or row.get("album") or {}
        album = str(album_obj.get("name", "")).strip() if isinstance(album_obj, dict) else ""
        cover_url = None
        if isinstance(album_obj, dict):
            raw_pic = str(album_obj.get("picUrl", "")).strip()
            if raw_pic:
                cover_url = raw_pic.replace("http://", "https://", 1)

        raw_dt = row.get("dt") if row.get("dt") is not None else row.get("duration")
        duration_ms: int | None
        if raw_dt is None or str(raw_dt).strip() == "":
            duration_ms = None
        else:
            parsed_ms = safe_int(raw_dt)
            duration_ms = parsed_ms if parsed_ms != 0 else None

        parsed.append(
            LiveChartCandidate(
                title=title,
                artist=artist,
                album=album,
                duration_ms=duration_ms,
                region=f"ne-{chart_slug}",
                bucket=bucket,
                source_tag=f"netease_playlist:{playlist_id}",
                rank=rank,
                channels=channels,
                dayparts=dayparts,
                cover_url=cover_url,
            )
        )
    return parsed


def select_live_bucket_tracks(
    *,
    source_lists: list[list[LiveChartCandidate]],
    cap: int,
    seen_identities: set[str],
    seen_ids: set[str],
    live_artist_counts: dict[str, int],
    max_live_per_artist: int = 2,
    default_duration_ms: int = DEFAULT_DURATION_MS,
    min_duration_ms: int = MIN_DURATION_MS,
    max_duration_ms: int = MAX_DURATION_MS,
) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    """Interleave sources in a bucket, filter to radio-grade quality, deduplicate, and cap."""
    if cap <= 0 or not source_lists:
        return []

    accepted: list[tuple[dict[str, Any], dict[str, Any]]] = []
    max_len = max((len(rows) for rows in source_lists), default=0)

    for idx in range(max_len):
        if len(accepted) >= cap:
            break
        for rows in source_lists:
            if len(accepted) >= cap:
                break
            if idx >= len(rows):
                continue
            candidate = rows[idx]
            resolved_duration = filter_live_candidate(
                candidate=candidate,
                default_duration_ms=default_duration_ms,
                min_duration_ms=min_duration_ms,
                max_duration_ms=max_duration_ms,
            )
            if resolved_duration is None:
                continue

            identity = title_artist_identity(candidate.title, candidate.artist)
            if identity in seen_identities:
                continue

            artist_key = normalize_radio_artist(candidate.artist)
            if max_live_per_artist > 0 and live_artist_counts.get(artist_key, 0) >= max_live_per_artist:
                continue

            track_id = build_live_track_id(
                region=candidate.region,
                title=candidate.title,
                artist=candidate.artist,
            )
            if track_id in seen_ids:
                continue

            seen_identities.add(identity)
            seen_ids.add(track_id)
            live_artist_counts[artist_key] = live_artist_counts.get(artist_key, 0) + 1

            catalog_track = {
                "id": track_id,
                "title": candidate.title.strip(),
                "artist": candidate.artist.strip(),
                "album": candidate.album.strip(),
                "duration_ms": resolved_duration,
                "channels": list(candidate.channels),
                "dayparts": list(candidate.dayparts),
            }
            meta = {
                "cover_url": candidate.cover_url,
                "score": round(max(0.1, 1.0 - (candidate.rank - 1) * 0.015), 6),
                "source_tags": [candidate.source_tag, f"live_{candidate.bucket}"],
                "rank_signals": {candidate.source_tag: candidate.rank},
            }
            accepted.append((catalog_track, meta))

    return accepted


def filter_live_candidate(
    *,
    candidate: LiveChartCandidate,
    default_duration_ms: int = DEFAULT_DURATION_MS,
    min_duration_ms: int = MIN_DURATION_MS,
    max_duration_ms: int = MAX_DURATION_MS,
) -> int | None:
    """Validate radio quality of a live chart track; return resolved duration_ms or None."""
    title = candidate.title.strip()
    artist = candidate.artist.strip()
    album = candidate.album.strip()
    if not title or not artist:
        return None
    if not normalize_text(title) or not normalize_text(artist):
        return None

    combined_lower = f"{title} {artist} {album}".lower()
    if (
        "http://" in combined_lower
        or "https://" in combined_lower
        or FORBIDDEN_PROVIDER_TOKEN in combined_lower
    ):
        return None

    if is_rejected_radio_variant(title):
        return None

    if candidate.duration_ms is None:
        resolved_duration = default_duration_ms
    else:
        resolved_duration = int(candidate.duration_ms)
        if resolved_duration < min_duration_ms or resolved_duration > max_duration_ms:
            return None

    if not candidate.channels or not candidate.dayparts:
        return None

    return resolved_duration


def is_rejected_radio_variant(title: str) -> bool:
    """Return True if a track title matches non-radio junk variants."""
    if REJECTED_TITLE_RE.search(title):
        return True
    if REJECTED_LIVE_TAG_RE.search(title):
        return True
    lowered = title.lower()
    return any(token in lowered for token in REJECTED_CJK_TOKENS)


def build_live_track_id(region: str, title: str, artist: str) -> str:
    """Deterministic lowercase ASCII track ID: live-{region}-{sha1_8}."""
    region_slug = sanitize_slug(region) or "global"
    identity = title_artist_identity(title, artist)
    sha1_8 = hashlib.sha1(identity.encode("utf-8")).hexdigest()[:8]
    return f"live-{region_slug}-{sha1_8}"


def generate_prism_radio_schedule(
    catalog: dict[str, Any],
    channel_id: str,
    edition_date: date | str,
    *,
    utc_day_aligned: bool = False,
) -> list[dict[str, Any]]:
    """Generate a deterministic 24-hour broadcast schedule using prism-radio-v1.

    When utc_day_aligned=False (default), timestamps and daypart minutes follow
    PRISM-RADIO-V1-SPEC.md §3 verbatim (Beijing 00:00..24:00+08:00), producing
    bit-exact output across Swift, Kotlin, and C#.

    When utc_day_aligned=True, timestamps span 00:00:00Z..24:00:00Z UTC for the
    edition_date (for 24/7 UTC schedules/YYYY-MM-DD.json) while still selecting
    curated-fm dayparts from the Beijing local minute of each UTC slot instant.
    """
    date_obj = edition_date if isinstance(edition_date, date) else date.fromisoformat(edition_date)
    date_str = date_obj.isoformat()

    channels = catalog.get("channels", [])
    channel = next((ch for ch in channels if ch.get("id") == channel_id), None)
    if channel is None:
        channel = next((ch for ch in channels if ch.get("id") == DEFAULT_CHANNEL_ID), None)
    if channel is None and channels:
        channel = channels[0]
    if channel is None:
        return []

    resolved_channel_id = str(channel["id"])
    uses_dayparts = bool(channel.get("uses_dayparts", False))

    channel_pool = [
        track
        for track in catalog.get("tracks", [])
        if resolved_channel_id in track.get("channels", [])
    ]
    if not channel_pool:
        return []

    daypart_pools: dict[str, list[dict[str, Any]]] = {}
    for dp in VALID_DAYPARTS:
        filtered = [track for track in channel_pool if dp in track.get("dayparts", [])]
        daypart_pools[dp] = filtered if filtered else channel_pool

    rng = SplitMix64(fnv1a_64(f"{resolved_channel_id}:{date_str}"))
    queues: dict[str, list[dict[str, Any]]] = {}
    recent_artists: list[str] = []
    last_track_id: str | None = None

    if utc_day_aligned:
        day_start_utc = datetime(date_obj.year, date_obj.month, date_obj.day, 0, 0, 0, tzinfo=UTC)
    else:
        day_start_utc = datetime(date_obj.year, date_obj.month, date_obj.day, 0, 0, 0, tzinfo=BEIJING).astimezone(UTC)

    programs: list[dict[str, Any]] = []
    cursor_ms = 0
    slot = 0

    while cursor_ms < DAY_MS:
        slot += 1
        if utc_day_aligned:
            beijing_dt = (day_start_utc + timedelta(milliseconds=cursor_ms)).astimezone(BEIJING)
            minute_of_day = beijing_dt.hour * 60 + beijing_dt.minute
        else:
            minute_of_day = cursor_ms // 60_000

        dp = daypart_for_beijing_minute(minute_of_day)
        pool_key = dp if uses_dayparts else "all"
        pool = daypart_pools[dp] if uses_dayparts else channel_pool

        queue = queues.get(pool_key)
        if queue is None:
            queue = fisher_yates(pool, rng)
            queues[pool_key] = queue

        track = pick_next_prism_track(
            queue=queue,
            pool=pool,
            rng=rng,
            recent_artists=recent_artists,
            last_track_id=last_track_id,
        )

        slot_duration_ms = max(int(track["duration_ms"]), MIN_SLOT_DURATION_MS)
        end_ms = min(cursor_ms + slot_duration_ms, DAY_MS)
        start_at = day_start_utc + timedelta(milliseconds=cursor_ms)
        end_at = day_start_utc + timedelta(milliseconds=end_ms)

        programs.append(
            {
                "slot": slot,
                "station_track_id": f"{resolved_channel_id}:{date_str}:{slot:03d}:{track['id']}",
                "channel_id": resolved_channel_id,
                "window": dp if uses_dayparts else "all-day",
                "start_at": start_at,
                "end_at": end_at,
                "duration_ms": end_ms - cursor_ms,
                "slot_duration_ms": slot_duration_ms,
                "track": track,
            }
        )

        recent_artists.append(normalize_radio_artist(track["artist"]))
        if len(recent_artists) > ARTIST_SPACING_WINDOW:
            recent_artists.pop(0)

        last_track_id = str(track["id"])
        cursor_ms = end_ms

    return programs


def pick_next_prism_track(
    *,
    queue: list[dict[str, Any]],
    pool: list[dict[str, Any]],
    rng: SplitMix64,
    recent_artists: list[str],
    last_track_id: str | None,
) -> dict[str, Any]:
    """Select next track from queue enforcing strict 3-track artist spacing."""
    if not queue:
        queue.extend(fisher_yates(pool, rng))

    def find_match(window_len: int) -> int | None:
        blocked = recent_artists[-window_len:] if window_len > 0 else []
        for idx, candidate in enumerate(queue):
            if candidate["id"] == last_track_id:
                continue
            artist_key = normalize_radio_artist(candidate["artist"])
            if artist_key not in blocked:
                return idx
        return None

    match = find_match(ARTIST_SPACING_WINDOW)
    if match is None and len(queue) < len(pool):
        queue.extend(fisher_yates(pool, rng))
        match = find_match(ARTIST_SPACING_WINDOW)

    if match is not None:
        return queue.pop(match)

    for fallback_window in range(ARTIST_SPACING_WINDOW - 1, -1, -1):
        match = find_match(fallback_window)
        if match is not None:
            return queue.pop(match)

    return queue.pop(0)


def build_schedule(
    *,
    station: dict[str, Any],
    catalog: dict[str, Any],
    track_meta: dict[str, dict[str, Any]],
    edition_date: date,
    generated_at: datetime,
    service_windows: list[tuple[datetime, datetime, str]],
    off_air_windows: list[tuple[datetime, datetime, str]],
    source_snapshot: list[dict[str, Any]],
) -> dict[str, Any]:
    """Assemble backward-compatible daily_schedule.schema.json payload."""
    default_channel = str(station.get("default_channel_id", DEFAULT_CHANNEL_ID))
    lyrics_order = list(station.get("lyrics", {}).get("preferred_order", ["qqmusic", "lrclib"]))
    reserve_track_count = int(station.get("schedule", {}).get("reserve_track_count", 12))

    programs = generate_prism_radio_schedule(
        catalog=catalog,
        channel_id=default_channel,
        edition_date=edition_date,
        utc_day_aligned=True,
    )

    tracks_payload: list[dict[str, Any]] = []
    for program in programs:
        track = program["track"]
        track_id = str(track["id"])
        meta = track_meta.get(track_id, {})
        tracks_payload.append(
            {
                "slot": program["slot"],
                "station_track_id": program["station_track_id"],
                "channel_id": program["channel_id"],
                "window": program["window"],
                "start_at": iso_z(program["start_at"]),
                "end_at": iso_z(program["end_at"]),
                "duration_ms": int(program["duration_ms"]),
                "title": str(track["title"]),
                "artist": str(track["artist"]),
                "album": str(track.get("album", "")),
                "audio_url": None,
                "audio_provider": AUDIO_PROVIDER_ID,
                "provider_track_id": track_id,
                "isrc": None,
                "cover_url": meta.get("cover_url"),
                "score": round(float(meta.get("score", 1.0)), 6),
                "source_tags": sorted(set(meta.get("source_tags", ["radio_curated_seed"]))),
                "rank_signals": dict(meta.get("rank_signals", {})),
                "search_hints": {
                    "query": f"{track['title']} {track['artist']}".strip(),
                    "title_variants": [str(track["title"])],
                    "artist_variants": [str(track["artist"])],
                },
                "lyrics_hints": {
                    "preferred_order": lyrics_order,
                },
            }
        )

    curated_pool = [
        track
        for track in catalog.get("tracks", [])
        if default_channel in track.get("channels", [])
    ]
    reserve_rng = SplitMix64(fnv1a_64(f"reserve:{default_channel}:{edition_date.isoformat()}"))
    shuffled_reserve = fisher_yates(curated_pool, reserve_rng)
    reserve_tracks: list[dict[str, Any]] = []
    seen_reserve_artists: set[str] = set()
    for item in shuffled_reserve:
        if len(reserve_tracks) >= reserve_track_count:
            break
        artist_key = normalize_radio_artist(item["artist"])
        if artist_key in seen_reserve_artists:
            continue
        seen_reserve_artists.add(artist_key)
        meta = track_meta.get(item["id"], {})
        reserve_tracks.append(
            {
                "title": str(item["title"]),
                "artist": str(item["artist"]),
                "album": str(item.get("album", "")),
                "duration_ms": int(item["duration_ms"]),
                "audio_url": None,
                "audio_provider": AUDIO_PROVIDER_ID,
                "provider_track_id": str(item["id"]),
                "cover_url": meta.get("cover_url"),
                "score": round(float(meta.get("score", 1.0)), 6),
            }
        )

    return {
        "schema_version": int(station["schema_version"]),
        "station_id": str(station["station_id"]),
        "edition_date": edition_date.isoformat(),
        "timezone": str(station["timezone"]),
        "generated_at": iso_z(generated_at),
        "generator_version": GENERATOR_VERSION,
        "generation_mode": GENERATION_MODE,
        "schedule_algorithm": SCHEDULE_ALGORITHM,
        "channel_id": default_channel,
        "play_policy": {
            "mode": "strict",
            "join_mid_track": True,
            "allowed_drift_ms": 1200,
        },
        "service_windows": format_windows(service_windows),
        "off_air_windows": format_windows(off_air_windows),
        "source_snapshot": source_snapshot,
        "tracks": tracks_payload,
        "reserve_tracks": reserve_tracks,
        "playable_track_count": count_playable_tracks(tracks_payload),
        "playable_candidate_count": 0,
    }


def validate_radio_catalog(catalog: dict[str, Any]) -> None:
    """Enforce strict prism-radio-v1 schema invariants before publishing."""
    if catalog.get("schema_version") != 1:
        raise ValueError(f"Invalid schema_version: {catalog.get('schema_version')!r}")
    if catalog.get("schedule_algorithm") != SCHEDULE_ALGORITHM:
        raise ValueError(f"Invalid schedule_algorithm: {catalog.get('schedule_algorithm')!r}")
    if catalog.get("timezone") != CATALOG_TIMEZONE:
        raise ValueError(f"Invalid timezone: {catalog.get('timezone')!r}")

    channels = catalog.get("channels", [])
    channel_ids = [ch.get("id") for ch in channels]
    if tuple(channel_ids) != EXPECTED_CHANNEL_IDS:
        raise ValueError(f"Expected channels {EXPECTED_CHANNEL_IDS}, got {channel_ids}")

    tracks = catalog.get("tracks", [])
    if len(tracks) < 50:
        raise ValueError(f"Catalog must have >= 50 tracks (got {len(tracks)})")

    seen_ids: set[str] = set()
    seen_identities: set[str] = set()
    expected_track_keys = {"id", "title", "artist", "album", "duration_ms", "channels", "dayparts"}
    for track in tracks:
        if set(track.keys()) != expected_track_keys:
            raise ValueError(f"Unexpected track keys for {track.get('id')!r}: {sorted(track.keys())}")
        tid = str(track["id"])
        if not VALID_TRACK_ID_RE.match(tid):
            raise ValueError(f"Invalid track id slug: {tid!r}")
        if tid in seen_ids:
            raise ValueError(f"Duplicate track id: {tid!r}")
        seen_ids.add(tid)

        identity = title_artist_identity(str(track["title"]), str(track["artist"]))
        if identity in seen_identities:
            raise ValueError(f"Duplicate (title, artist) identity: {identity!r}")
        seen_identities.add(identity)

        duration_ms = int(track["duration_ms"])
        if duration_ms < MIN_DURATION_MS or duration_ms > MAX_DURATION_MS:
            raise ValueError(f"Duration out of bounds for {tid}: {duration_ms}")

        if not track["channels"] or any(ch not in EXPECTED_CHANNEL_IDS for ch in track["channels"]):
            raise ValueError(f"Invalid channels for {tid}: {track['channels']}")
        if not track["dayparts"] or any(dp not in VALID_DAYPARTS for dp in track["dayparts"]):
            raise ValueError(f"Invalid dayparts for {tid}: {track['dayparts']}")

    for ch_id in EXPECTED_CHANNEL_IDS:
        count = sum(1 for t in tracks if ch_id in t["channels"])
        if count < 50:
            raise ValueError(f"Channel {ch_id} has fewer than 50 tracks ({count})")

    curated_tracks = [t for t in tracks if DEFAULT_CHANNEL_ID in t["channels"]]
    for dp in VALID_DAYPARTS:
        count = sum(1 for t in curated_tracks if dp in t["dayparts"])
        if count < 30:
            raise ValueError(f"curated-fm daypart {dp} has fewer than 30 tracks ({count})")

    serialized = json.dumps(catalog, ensure_ascii=False)
    lowered = serialized.lower()
    if "http://" in lowered or "https://" in lowered:
        raise ValueError("radio-catalog-v1.json must not contain embedded HTTP(S) URLs.")
    if FORBIDDEN_PROVIDER_TOKEN in lowered:
        raise ValueError("radio-catalog-v1.json must not contain forbidden legacy provider references.")


def normalize_channel_entry(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": str(row["id"]).strip(),
        "name_zh_hans": str(row["name_zh_hans"]).strip(),
        "name_zh_hant": str(row["name_zh_hant"]).strip(),
        "name_en": str(row["name_en"]).strip(),
        "tagline_zh_hans": str(row["tagline_zh_hans"]).strip(),
        "tagline_zh_hant": str(row["tagline_zh_hant"]).strip(),
        "tagline_en": str(row["tagline_en"]).strip(),
        "uses_dayparts": bool(row["uses_dayparts"]),
    }


def normalize_catalog_track(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": str(row["id"]).strip(),
        "title": str(row["title"]).strip(),
        "artist": str(row["artist"]).strip(),
        "album": str(row.get("album", "")).strip(),
        "duration_ms": int(row["duration_ms"]),
        "channels": [str(ch).strip() for ch in row.get("channels", []) if str(ch).strip()],
        "dayparts": [str(dp).strip() for dp in row.get("dayparts", []) if str(dp).strip()],
    }


def build_daily_windows(
    edition_date: date,
    off_air_specs: list[dict[str, str]],
) -> tuple[list[tuple[datetime, datetime, str]], list[tuple[datetime, datetime, str]]]:
    day_start = datetime.combine(edition_date, time(0, 0), tzinfo=UTC)
    day_end = day_start + timedelta(days=1)

    off_air_windows: list[tuple[datetime, datetime, str]] = []
    for spec in off_air_specs:
        start_time = parse_hhmm(spec["start"])
        end_time = parse_hhmm(spec["end"])
        start_dt = datetime.combine(edition_date, start_time, tzinfo=UTC)
        end_dt = datetime.combine(edition_date, end_time, tzinfo=UTC)
        if end_dt <= start_dt:
            end_dt += timedelta(days=1)
        start_dt = max(start_dt, day_start)
        end_dt = min(end_dt, day_end)
        if start_dt < end_dt:
            off_air_windows.append((start_dt, end_dt, spec.get("label", "off_air")))

    off_air_windows.sort(key=lambda item: item[0])

    service_windows: list[tuple[datetime, datetime, str]] = []
    cursor = day_start
    for start_dt, end_dt, _ in off_air_windows:
        if cursor < start_dt:
            service_windows.append((cursor, start_dt, "on_air"))
        cursor = max(cursor, end_dt)
    if cursor < day_end:
        service_windows.append((cursor, day_end, "on_air"))

    return service_windows, off_air_windows


def fetch_json(
    base_url: str,
    params: dict[str, str] | None = None,
    *,
    timeout: float = DEFAULT_REQUEST_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    query = urlencode(params) if params else ""
    url = f"{base_url}?{query}" if query else base_url
    request = Request(
        url,
        headers={
            "User-Agent": GENERATOR_VERSION,
            "Accept": "application/json",
        },
    )
    with urlopen(request, timeout=timeout) as response:
        payload = json.loads(response.read().decode("utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"Expected JSON object from {base_url}")
    return payload


def extract_itunes_label(value: Any) -> str:
    if isinstance(value, dict):
        return str(value.get("label", "")).strip()
    return str(value).strip() if value else ""


def upgrade_itunes_cover_url(url: str) -> str:
    return re.sub(r"/\d+x\d+bb\.", "/600x600bb.", url)


def resolve_target_date(station: dict[str, Any]) -> date:
    target_date = os.environ.get("TARGET_DATE", "").strip()
    if target_date:
        return date.fromisoformat(target_date)
    offset_days = int(station.get("default_target_offset_days", 1))
    return (now_utc() + timedelta(days=offset_days)).date()


def resolve_repo_path(relative_or_none: str | None, default_path: Path) -> Path:
    if not relative_or_none:
        return default_path
    candidate = Path(relative_or_none)
    return candidate if candidate.is_absolute() else ROOT / candidate


def load_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, payload: Any) -> None:
    """Atomically write UTF-8 (no BOM, LF line endings) JSON to disk."""
    path.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    tmp_path = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    try:
        with tmp_path.open("w", encoding="utf-8", newline="\n") as handle:
            handle.write(serialized)
        os.replace(tmp_path, path)
    except Exception:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise


def now_utc() -> datetime:
    return datetime.now(UTC).replace(microsecond=0)


def iso_z(value: datetime) -> str:
    return value.astimezone(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def parse_hhmm(value: str) -> time:
    hour_text, minute_text = value.split(":", maxsplit=1)
    return time(int(hour_text), int(minute_text))


def raw_url(owner: str, repo: str, branch: str, path: str) -> str:
    normalized = path.replace("\\", "/").lstrip("/")
    return f"https://raw.githubusercontent.com/{owner}/{repo}/{branch}/{normalized}"


def format_windows(
    windows: list[tuple[datetime, datetime, str]],
) -> list[dict[str, str]]:
    return [
        {
            "label": label,
            "start_at": iso_z(start_at),
            "end_at": iso_z(end_at),
        }
        for start_at, end_at, label in windows
    ]


def sanitize_slug(value: str) -> str:
    lowered = re.sub(r"[^a-z0-9]+", "-", value.strip().lower()).strip("-")
    return lowered


def title_artist_identity(title: str, artist: str) -> str:
    return f"{normalize_text(title)}::{normalize_text(artist)}"


def track_identity(candidate: CandidateTrack) -> str:
    return title_artist_identity(candidate.title, candidate.artist)


def normalize_text(value: str) -> str:
    simplified = value.lower()
    simplified = re.sub(r"\([^)]*\)", " ", simplified)
    simplified = re.sub(r"\[[^]]*\]", " ", simplified)
    simplified = re.sub(r"\b(feat|ft|with)\b", " ", simplified)
    simplified = re.sub(r"_+", " ", simplified)
    simplified = re.sub(r"[^\w]+", " ", simplified, flags=re.UNICODE)
    return " ".join(simplified.split())


def rank_candidates(candidates: Any) -> list[CandidateTrack]:
    return sorted(
        list(candidates),
        key=lambda item: (-item.score, normalize_text(item.artist), normalize_text(item.title)),
    )


def safe_int(value: Any) -> int:
    try:
        return int(float(str(value)))
    except (TypeError, ValueError):
        return 0


def clamp_duration_ms(value: int) -> int:
    return min(max(value, LEGACY_HOME_MIN_DURATION_MS), MAX_DURATION_MS)


def count_playable_tracks(tracks: list[dict[str, Any]]) -> int:
    return sum(1 for item in tracks if str(item.get("audio_url") or "").strip())


def __getattr__(name: str) -> Any:
    """Delegate untouched home-only legacy chart helpers to scripts/_home_chart_sources.py."""
    import _home_chart_sources

    if hasattr(_home_chart_sources, name):
        return getattr(_home_chart_sources, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


if __name__ == "__main__":
    main()
