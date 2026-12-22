"""Legacy candidate-pool ingestion retained strictly for untouched scripts/build_home.py.

HITS radio (scripts/build_hits.py) does NOT import or execute this module.
"""

from __future__ import annotations

import json
import os
import re
from http.client import RemoteDisconnected
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

from build_hits import (  # type: ignore
    CandidateTrack,
    clamp_duration_ms,
    fetch_json,
    load_json,
    normalize_text,
    rank_candidates,
    safe_int,
    track_identity,
)

HOME_SOURCES_GENERATOR_UA = "prismwave-home/0.5.0"
LASTFM_ENDPOINT = "https://ws.audioscrobbler.com/2.0/"
AUDIUS_API_BASE = "https://api.audius.co/v1"
DEEZER_API_BASE = "https://api.deezer.com"
ITUNES_RSS_URL = "https://itunes.apple.com/us/rss/topsongs/limit={limit}/json"
ROOT = Path(__file__).resolve().parents[1]
HOME_SOURCES_CONFIG_PATH = ROOT / "config" / "home_sources.json"
REGIONS_PATH = ROOT / "config" / "lastfm_regions.json"
DEMO_TRACKS_PATH = ROOT / "data" / "demo_tracks.json"

AUDIO_VARIANT_KEYWORDS = {
    "remix",
    "cover",
    "edit",
    "live",
    "mashup",
    "bootleg",
    "version",
    "vip",
    "flip",
    "instrumental",
    "karaoke",
    "nightcore",
    "rework",
}


def _resolve_home_station_config(station: dict[str, Any]) -> dict[str, Any]:
    if "source_weights" in station and "lastfm" in station:
        return station
    if HOME_SOURCES_CONFIG_PATH.is_file():
        base = load_json(HOME_SOURCES_CONFIG_PATH)
        if isinstance(base, dict):
            merged = dict(base)
            for key, value in station.items():
                if key not in merged:
                    merged[key] = value
            return merged
    return station


def load_candidate_pool(
    station: dict[str, Any],
) -> tuple[dict[str, CandidateTrack], list[dict[str, Any]]]:
    station = _resolve_home_station_config(station)
    merged: dict[str, CandidateTrack] = {}
    source_snapshot: list[dict[str, Any]] = []

    lastfm_api_key = os.environ.get("LASTFM_API_KEY", "").strip()
    lastfm_cfg = station["lastfm"]

    if lastfm_api_key:
        try:
            global_tracks = fetch_lastfm_global(
                api_key=lastfm_api_key,
                limit=int(lastfm_cfg["global_limit"]),
                weight=float(station["source_weights"]["lastfm_global"]),
            )
            merge_candidates(merged, global_tracks)
            source_snapshot.append(
                {
                    "source": "lastfm_global",
                    "status": "ok",
                    "candidate_count": len(global_tracks),
                }
            )
        except (HTTPError, URLError, TimeoutError, ValueError, RemoteDisconnected) as error:
            source_snapshot.append(
                {
                    "source": "lastfm_global",
                    "status": f"error:{type(error).__name__}",
                    "candidate_count": 0,
                }
            )

        for region in load_json(REGIONS_PATH):
            country = region["country"]
            try:
                region_tracks = fetch_lastfm_region(
                    api_key=lastfm_api_key,
                    country=country,
                    limit=int(lastfm_cfg["region_limit"]),
                    weight=float(region["weight"]),
                )
                merge_candidates(merged, region_tracks)
                source_snapshot.append(
                    {
                        "source": "lastfm_geo",
                        "scope": country,
                        "status": "ok",
                        "candidate_count": len(region_tracks),
                    }
                )
            except (HTTPError, URLError, TimeoutError, ValueError, RemoteDisconnected) as error:
                source_snapshot.append(
                    {
                        "source": "lastfm_geo",
                        "scope": country,
                        "status": f"error:{type(error).__name__}",
                        "candidate_count": 0,
                    }
                )

        tag_weight = float(station["source_weights"].get("lastfm_tag", 0.12))
        tag_limit = int(lastfm_cfg.get("tag_limit", 80))
        tags = lastfm_cfg.get("tags", [])
        per_tag_weight = tag_weight / max(len(tags), 1)
        for tag in tags:
            try:
                tag_tracks = fetch_lastfm_tag(
                    api_key=lastfm_api_key,
                    tag=tag,
                    limit=tag_limit,
                    weight=per_tag_weight,
                )
                merge_candidates(merged, tag_tracks)
                source_snapshot.append(
                    {
                        "source": "lastfm_tag",
                        "scope": tag,
                        "status": "ok",
                        "candidate_count": len(tag_tracks),
                    }
                )
            except (HTTPError, URLError, TimeoutError, ValueError, RemoteDisconnected) as error:
                source_snapshot.append(
                    {
                        "source": "lastfm_tag",
                        "scope": tag,
                        "status": f"error:{type(error).__name__}",
                        "candidate_count": 0,
                    }
                )
    else:
        source_snapshot.append(
            {
                "source": "lastfm_global",
                "status": "missing_api_key",
                "candidate_count": 0,
            }
        )

    audius_cfg = station.get("audius", {})

    try:
        audius_tracks = fetch_audius_trending(
            limit=int(audius_cfg.get("trending_limit", 180)),
            weight=float(station["source_weights"].get("audius_trending", 0.20)),
        )
        merge_candidates(merged, audius_tracks)
        source_snapshot.append(
            {
                "source": "audius_trending",
                "status": "ok",
                "candidate_count": len(audius_tracks),
                "playable_count": count_candidate_audio(audius_tracks),
            }
        )
    except (HTTPError, URLError, TimeoutError, ValueError, RemoteDisconnected) as error:
        source_snapshot.append(
            {
                "source": "audius_trending",
                "status": f"error:{type(error).__name__}",
                "candidate_count": 0,
                "playable_count": 0,
            }
        )

    try:
        monthly_tracks = fetch_audius_trending_monthly(
            limit=int(audius_cfg.get("trending_monthly_limit", 100)),
            weight=float(station["source_weights"].get("audius_trending_monthly", 0.10)),
        )
        merge_candidates(merged, monthly_tracks)
        source_snapshot.append(
            {
                "source": "audius_trending_monthly",
                "status": "ok",
                "candidate_count": len(monthly_tracks),
                "playable_count": count_candidate_audio(monthly_tracks),
            }
        )
    except (HTTPError, URLError, TimeoutError, ValueError, RemoteDisconnected) as error:
        source_snapshot.append(
            {
                "source": "audius_trending_monthly",
                "status": f"error:{type(error).__name__}",
                "candidate_count": 0,
                "playable_count": 0,
            }
        )

    genre_limits = audius_cfg.get("genre_limits", {})
    genre_weight = float(station["source_weights"].get("audius_genre", 0.10))
    per_genre_weight = genre_weight / max(len(genre_limits), 1)
    for genre, genre_limit in genre_limits.items():
        try:
            genre_tracks = fetch_audius_genre_trending(
                genre=genre,
                limit=int(genre_limit),
                weight=per_genre_weight,
            )
            merge_candidates(merged, genre_tracks)
            source_snapshot.append(
                {
                    "source": "audius_genre",
                    "scope": genre,
                    "status": "ok",
                    "candidate_count": len(genre_tracks),
                    "playable_count": count_candidate_audio(genre_tracks),
                }
            )
        except (HTTPError, URLError, TimeoutError, ValueError, RemoteDisconnected) as error:
            source_snapshot.append(
                {
                    "source": "audius_genre",
                    "scope": genre,
                    "status": f"error:{type(error).__name__}",
                    "candidate_count": 0,
                    "playable_count": 0,
                }
            )

    deezer_cfg = station.get("deezer", {})
    deezer_weight = float(station["source_weights"].get("deezer_chart", 0.0))
    if deezer_weight > 0:
        deezer_limit = int(deezer_cfg.get("chart_limit", 100))
        try:
            deezer_global = fetch_deezer_chart(
                limit=deezer_limit,
                weight=deezer_weight,
                genre_id=0,
            )
            merge_candidates(merged, deezer_global)
            source_snapshot.append(
                {
                    "source": "deezer_chart",
                    "status": "ok",
                    "candidate_count": len(deezer_global),
                    "playable_count": count_candidate_audio(deezer_global),
                }
            )
        except (HTTPError, URLError, TimeoutError, ValueError, RemoteDisconnected) as error:
            source_snapshot.append(
                {
                    "source": "deezer_chart",
                    "status": f"error:{type(error).__name__}",
                    "candidate_count": 0,
                    "playable_count": 0,
                }
            )

        deezer_genre_ids = deezer_cfg.get("genre_ids", {})
        per_genre_weight = deezer_weight / max(len(deezer_genre_ids) + 1, 1)
        for genre_name, genre_id in deezer_genre_ids.items():
            try:
                genre_tracks = fetch_deezer_chart(
                    limit=deezer_limit,
                    weight=per_genre_weight,
                    genre_id=int(genre_id),
                )
                merge_candidates(merged, genre_tracks)
                source_snapshot.append(
                    {
                        "source": "deezer_chart",
                        "scope": genre_name,
                        "status": "ok",
                        "candidate_count": len(genre_tracks),
                        "playable_count": count_candidate_audio(genre_tracks),
                    }
                )
            except (HTTPError, URLError, TimeoutError, ValueError, RemoteDisconnected) as error:
                source_snapshot.append(
                    {
                        "source": "deezer_chart",
                        "scope": genre_name,
                        "status": f"error:{type(error).__name__}",
                        "candidate_count": 0,
                        "playable_count": 0,
                    }
                )

    itunes_cfg = station.get("itunes", {})
    itunes_weight = float(station["source_weights"].get("itunes_rss", 0.0))
    if itunes_weight > 0:
        itunes_limit = int(itunes_cfg.get("rss_limit", 200))
        try:
            itunes_tracks = fetch_itunes_rss(
                limit=itunes_limit,
                weight=itunes_weight,
            )
            merge_candidates(merged, itunes_tracks)
            source_snapshot.append(
                {
                    "source": "itunes_rss",
                    "status": "ok",
                    "candidate_count": len(itunes_tracks),
                    "playable_count": count_candidate_audio(itunes_tracks),
                }
            )
        except (HTTPError, URLError, TimeoutError, ValueError, RemoteDisconnected) as error:
            source_snapshot.append(
                {
                    "source": "itunes_rss",
                    "status": f"error:{type(error).__name__}",
                    "candidate_count": 0,
                    "playable_count": 0,
                }
            )

    spotify_cfg = station.get("spotify", {})
    spotify_weight = float(station["source_weights"].get("spotify_trending", 0.0))
    spotify_api_key = os.environ.get("SPOTIFY_API_KEY", "").strip()
    if spotify_weight > 0 and spotify_api_key:
        try:
            spotify_tracks = fetch_spotify_trending(
                limit=int(spotify_cfg.get("trending_limit", 200)),
                weight=spotify_weight,
                api_key=spotify_api_key,
            )
            merge_candidates(merged, spotify_tracks)
            source_snapshot.append(
                {
                    "source": "spotify_trending",
                    "status": "ok",
                    "candidate_count": len(spotify_tracks),
                    "playable_count": count_candidate_audio(spotify_tracks),
                }
            )
        except (HTTPError, URLError, TimeoutError, ValueError, RemoteDisconnected) as error:
            source_snapshot.append(
                {
                    "source": "spotify_trending",
                    "status": f"error:{type(error).__name__}",
                    "candidate_count": 0,
                    "playable_count": 0,
                }
            )
    else:
        source_snapshot.append(
            {
                "source": "spotify_trending",
                "status": "skipped:missing_api_key" if not spotify_api_key else "skipped:zero_weight",
                "candidate_count": 0,
                "playable_count": 0,
            }
        )

    youtube_cfg = station.get("youtube", {})
    youtube_weight = float(station["source_weights"].get("youtube_trending", 0.0))
    if youtube_weight > 0:
        try:
            youtube_tracks = fetch_youtube_trending_music(
                limit=int(youtube_cfg.get("trending_limit", 150)),
                weight=youtube_weight,
            )
            merge_candidates(merged, youtube_tracks)
            source_snapshot.append(
                {
                    "source": "youtube_trending_music",
                    "status": "ok",
                    "candidate_count": len(youtube_tracks),
                    "playable_count": count_candidate_audio(youtube_tracks),
                }
            )
        except (HTTPError, URLError, TimeoutError, ValueError, RemoteDisconnected) as error:
            source_snapshot.append(
                {
                    "source": "youtube_trending_music",
                    "status": f"error:{type(error).__name__}",
                    "candidate_count": 0,
                    "playable_count": 0,
                }
            )
    else:
        source_snapshot.append(
            {
                "source": "youtube_trending_music",
                "status": "skipped:zero_weight",
                "candidate_count": 0,
                "playable_count": 0,
            }
        )

    soundcloud_cfg = station.get("soundcloud", {})
    soundcloud_weight = float(station["source_weights"].get("soundcloud_rising", 0.0))
    if soundcloud_weight > 0:
        try:
            soundcloud_tracks = fetch_soundcloud_rising(
                limit=int(soundcloud_cfg.get("rising_limit", 100)),
                weight=soundcloud_weight,
            )
            merge_candidates(merged, soundcloud_tracks)
            source_snapshot.append(
                {
                    "source": "soundcloud_rising",
                    "status": "ok",
                    "candidate_count": len(soundcloud_tracks),
                    "playable_count": count_candidate_audio(soundcloud_tracks),
                }
            )
        except (HTTPError, URLError, TimeoutError, ValueError, RemoteDisconnected) as error:
            source_snapshot.append(
                {
                    "source": "soundcloud_rising",
                    "status": f"error:{type(error).__name__}",
                    "candidate_count": 0,
                    "playable_count": 0,
                }
            )
    else:
        source_snapshot.append(
            {
                "source": "soundcloud_rising",
                "status": "skipped:zero_weight",
                "candidate_count": 0,
                "playable_count": 0,
            }
        )

    itunes_multi_country_cfg = station.get("itunes_multi_country", {})
    itunes_multi_weight = float(station["source_weights"].get("itunes_multi_country", 0.0))
    if itunes_multi_weight > 0:
        countries = itunes_multi_country_cfg.get("countries", [])
        per_country_weight = itunes_multi_weight / max(len(countries), 1)
        for country in countries:
            try:
                country_tracks = fetch_itunes_rss_country(
                    limit=int(itunes_multi_country_cfg.get("country_limit", 100)),
                    weight=per_country_weight,
                    country=country,
                )
                merge_candidates(merged, country_tracks)
                source_snapshot.append(
                    {
                        "source": "itunes_multi_country",
                        "scope": country,
                        "status": "ok",
                        "candidate_count": len(country_tracks),
                        "playable_count": count_candidate_audio(country_tracks),
                    }
                )
            except (HTTPError, URLError, TimeoutError, ValueError, RemoteDisconnected) as error:
                source_snapshot.append(
                    {
                        "source": "itunes_multi_country",
                        "scope": country,
                        "status": f"error:{type(error).__name__}",
                        "candidate_count": 0,
                        "playable_count": 0,
                    }
                )

    if not merged:
        bootstrap_tracks = load_bootstrap_tracks(
            weight=float(station["source_weights"]["bootstrap_seed"])
        )
        merge_candidates(merged, bootstrap_tracks)
        source_snapshot.append(
            {
                "source": "bootstrap_seed",
                "status": "ok",
                "candidate_count": len(bootstrap_tracks),
                "playable_count": count_candidate_audio(bootstrap_tracks),
            }
        )

    return merged, source_snapshot


def load_bootstrap_tracks(weight: float) -> list[CandidateTrack]:
    demo_rows = load_json(DEMO_TRACKS_PATH)
    total = max(len(demo_rows), 1)
    candidates: list[CandidateTrack] = []
    for index, row in enumerate(demo_rows, start=1):
        score = rank_score(index, total) * weight
        candidates.append(
            CandidateTrack(
                title=row["title"].strip(),
                artist=row["artist"].strip(),
                album=row.get("album", "").strip(),
                duration_ms=clamp_duration_ms(int(row.get("duration_ms", 210000))),
                score=score,
                audio_url=(row.get("audio_url") or "").strip() or None,
                audio_provider=(row.get("audio_provider") or "").strip() or None,
                provider_track_id=(row.get("provider_track_id") or "").strip() or None,
                rank_signals={"bootstrap_seed": index},
                source_tags={"bootstrap_seed"},
                title_variants={row["title"].strip()},
                artist_variants={row["artist"].strip()},
            )
        )
    return candidates


def fetch_lastfm_global(api_key: str, limit: int, weight: float) -> list[CandidateTrack]:
    payload = fetch_json(
        LASTFM_ENDPOINT,
        {
            "method": "chart.gettoptracks",
            "api_key": api_key,
            "format": "json",
            "limit": str(limit),
        },
        timeout=15,
    )
    return parse_lastfm_tracks(
        rows=payload.get("tracks", {}).get("track", []),
        source_label="lastfm_global",
        weight=weight,
        limit=limit,
    )


def fetch_lastfm_region(
    api_key: str,
    country: str,
    limit: int,
    weight: float,
) -> list[CandidateTrack]:
    payload = fetch_json(
        LASTFM_ENDPOINT,
        {
            "method": "geo.gettoptracks",
            "api_key": api_key,
            "country": country,
            "format": "json",
            "limit": str(limit),
        },
        timeout=15,
    )
    return parse_lastfm_tracks(
        rows=payload.get("tracks", {}).get("track", []),
        source_label=f"lastfm_geo:{country}",
        weight=weight,
        limit=limit,
    )


def fetch_lastfm_tag(
    api_key: str,
    tag: str,
    limit: int,
    weight: float,
) -> list[CandidateTrack]:
    payload = fetch_json(
        LASTFM_ENDPOINT,
        {
            "method": "tag.gettoptracks",
            "tag": tag,
            "api_key": api_key,
            "format": "json",
            "limit": str(limit),
        },
        timeout=15,
    )
    return parse_lastfm_tracks(
        rows=payload.get("tracks", {}).get("track", []),
        source_label=f"lastfm_tag:{tag}",
        weight=weight,
        limit=limit,
    )


def fetch_audius_trending(limit: int, weight: float) -> list[CandidateTrack]:
    payload = fetch_json(
        f"{AUDIUS_API_BASE}/tracks/trending",
        {"time": "week", "limit": str(limit)},
        timeout=15,
    )
    rows = payload.get("data", [])
    if not isinstance(rows, list):
        raise ValueError("Unexpected Audius trending payload.")
    return parse_audius_tracks(
        rows=rows,
        source_label="audius_trending",
        weight=weight,
        limit=limit,
    )


def fetch_audius_trending_monthly(limit: int, weight: float) -> list[CandidateTrack]:
    payload = fetch_json(
        f"{AUDIUS_API_BASE}/tracks/trending",
        {"time": "month", "limit": str(limit)},
        timeout=15,
    )
    rows = payload.get("data", [])
    if not isinstance(rows, list):
        raise ValueError("Unexpected Audius monthly trending payload.")
    return parse_audius_tracks(
        rows=rows,
        source_label="audius_trending_monthly",
        weight=weight,
        limit=limit,
    )


def fetch_audius_genre_trending(
    genre: str,
    limit: int,
    weight: float,
) -> list[CandidateTrack]:
    payload = fetch_json(
        f"{AUDIUS_API_BASE}/tracks/trending",
        {"genre": genre, "time": "week", "limit": str(limit)},
        timeout=15,
    )
    rows = payload.get("data", [])
    if not isinstance(rows, list):
        raise ValueError(f"Unexpected Audius genre trending payload for {genre}.")
    return parse_audius_tracks(
        rows=rows,
        source_label=f"audius_genre:{genre}",
        weight=weight,
        limit=limit,
    )


def fetch_deezer_chart(
    limit: int,
    weight: float,
    genre_id: int = 0,
) -> list[CandidateTrack]:
    url = f"{DEEZER_API_BASE}/chart/{genre_id}/tracks" if genre_id > 0 else f"{DEEZER_API_BASE}/chart/0/tracks"
    payload = fetch_json(url, {"limit": str(limit)}, timeout=15)
    rows = payload.get("data", [])
    if not isinstance(rows, list):
        raise ValueError(f"Unexpected Deezer chart payload for genre {genre_id}.")
    source_label = f"deezer_chart:{genre_id}" if genre_id > 0 else "deezer_chart"
    return parse_deezer_tracks(
        rows=rows,
        source_label=source_label,
        weight=weight,
        limit=limit,
    )


def parse_deezer_tracks(
    rows: list[dict[str, Any]],
    source_label: str,
    weight: float,
    limit: int,
) -> list[CandidateTrack]:
    parsed: list[CandidateTrack] = []
    total = max(limit, len(rows), 1)
    for index, row in enumerate(rows, start=1):
        title = str(row.get("title", "")).strip()
        artist_data = row.get("artist", {})
        artist = str(artist_data.get("name", "")).strip() if isinstance(artist_data, dict) else ""
        if not title or not artist:
            continue

        duration_seconds = safe_int(row.get("duration"))
        album_data = row.get("album", {})
        cover_url = None
        if isinstance(album_data, dict):
            cover_url = str(album_data.get("cover", "")).strip() or None

        parsed.append(
            CandidateTrack(
                title=title,
                artist=artist,
                duration_ms=clamp_duration_ms(
                    duration_seconds * 1000 if duration_seconds else 210000
                ),
                score=rank_score(index, total) * weight,
                audio_url=None,
                audio_provider=None,
                provider_track_id=None,
                cover_url=cover_url,
                rank_signals={source_label: index},
                source_tags={source_label, "deezer"},
                title_variants={title},
                artist_variants={artist},
            )
        )
    return parsed


def fetch_itunes_rss(limit: int, weight: float) -> list[CandidateTrack]:
    url = ITUNES_RSS_URL.format(limit=min(limit, 200))
    payload = fetch_json(url, {}, timeout=15)
    feed = payload.get("feed", {})
    rows = feed.get("entry", [])
    if not isinstance(rows, list):
        raise ValueError("Unexpected iTunes RSS payload.")
    return parse_itunes_rss_tracks(
        rows=rows,
        source_label="itunes_rss",
        weight=weight,
        limit=limit,
    )


def fetch_itunes_rss_country(
    limit: int,
    weight: float,
    country: str,
) -> list[CandidateTrack]:
    rss_url = f"https://itunes.apple.com/{country}/rss/topsongs/limit={min(limit, 200)}/json"
    payload = fetch_json(rss_url, {}, timeout=15)
    feed = payload.get("feed", {})
    rows = feed.get("entry", [])
    if not isinstance(rows, list):
        raise ValueError(f"Unexpected iTunes RSS payload for country={country}.")
    return parse_itunes_rss_tracks(
        rows=rows,
        source_label=f"itunes_rss_{country}",
        weight=weight,
        limit=limit,
    )


def parse_itunes_rss_tracks(
    rows: list[dict[str, Any]],
    source_label: str,
    weight: float,
    limit: int,
) -> list[CandidateTrack]:
    parsed: list[CandidateTrack] = []
    total = max(limit, len(rows), 1)
    for index, row in enumerate(rows, start=1):
        title = extract_itunes_label(row.get("im:name"))
        artist = extract_itunes_label(row.get("im:artist"))
        if not title or not artist:
            continue

        album_data = row.get("im:collection", {})
        album = extract_itunes_label(album_data.get("im:name")) if isinstance(album_data, dict) else ""

        cover_url = None
        images = row.get("im:image", [])
        if isinstance(images, list) and images:
            cover_url = extract_itunes_label(images[-1])

        parsed.append(
            CandidateTrack(
                title=title,
                artist=artist,
                album=album,
                duration_ms=210000,
                score=rank_score(index, total) * weight,
                audio_url=None,
                audio_provider=None,
                provider_track_id=None,
                cover_url=cover_url,
                rank_signals={source_label: index},
                source_tags={source_label, "itunes"},
                title_variants={title},
                artist_variants={artist},
            )
        )
    return parsed


def extract_itunes_label(value: Any) -> str:
    if isinstance(value, dict):
        return str(value.get("label", "")).strip()
    return str(value).strip() if value else ""


def fetch_spotify_trending(limit: int, weight: float, api_key: str) -> list[CandidateTrack]:
    playlist_id = "37i9dQZF1DXcBWIGoYBM5M"
    url = f"https://api.spotify.com/v1/playlists/{playlist_id}/tracks"
    req = Request(
        url,
        headers={
            "Authorization": f"Bearer {api_key}",
            "User-Agent": HOME_SOURCES_GENERATOR_UA,
        },
    )
    with urlopen(req, timeout=15) as response:
        payload = json.loads(response.read().decode("utf-8"))

    rows = payload.get("items", [])
    if not isinstance(rows, list):
        raise ValueError("Unexpected Spotify playlist payload.")

    parsed: list[CandidateTrack] = []
    total = max(len(rows), 1)
    for index, item in enumerate(rows, start=1):
        track = item.get("track", {}) if isinstance(item, dict) else {}
        if not isinstance(track, dict):
            continue
        title = str(track.get("name", "")).strip()
        artists_data = track.get("artists", [])
        artist = str(artists_data[0].get("name", "")).strip() if isinstance(artists_data, list) and artists_data else ""
        if not title or not artist:
            continue

        album_data = track.get("album", {})
        album = ""
        cover_url = None
        if isinstance(album_data, dict):
            album = str(album_data.get("name", "")).strip()
            images = album_data.get("images", [])
            if isinstance(images, list) and images:
                cover_url = str(images[0].get("url", "")).strip() or None

        duration_ms = safe_int(track.get("duration_ms")) or 210000
        spotify_id = str(track.get("id", "")).strip()

        parsed.append(
            CandidateTrack(
                title=title,
                artist=artist,
                album=album,
                duration_ms=duration_ms,
                score=rank_score(index, total) * weight,
                cover_url=cover_url,
                provider_track_id=spotify_id,
                rank_signals={"spotify_trending": index},
                source_tags={"spotify_trending", "spotify"},
                title_variants={title},
                artist_variants={artist},
            )
        )
    return parsed[:limit]


def fetch_youtube_trending_music(limit: int, weight: float) -> list[CandidateTrack]:
    youtube_api_key = os.environ.get("YOUTUBE_API_KEY", "").strip()
    if not youtube_api_key:
        raise ValueError("YOUTUBE_API_KEY not configured")

    search_url = "https://www.googleapis.com/youtube/v3/search"
    params = {
        "part": "snippet",
        "type": "video",
        "videoCategoryId": "10",
        "order": "viewCount",
        "maxResults": str(min(limit, 50)),
        "key": youtube_api_key,
        "q": "official music video 2026",
    }
    req = Request(
        f"{search_url}?{urlencode(params)}",
        headers={"User-Agent": HOME_SOURCES_GENERATOR_UA},
    )
    with urlopen(req, timeout=15) as response:
        payload = json.loads(response.read().decode("utf-8"))

    rows = payload.get("items", [])
    if not isinstance(rows, list):
        raise ValueError("Unexpected YouTube search payload.")

    parsed: list[CandidateTrack] = []
    total = max(len(rows), 1)
    for index, item in enumerate(rows, start=1):
        if not isinstance(item, dict):
            continue
        snippet = item.get("snippet", {})
        if not isinstance(snippet, dict):
            continue
        title = str(snippet.get("title", "")).strip()
        channel = str(snippet.get("channelTitle", "")).strip()
        if not title or not channel:
            continue

        clean_title = re.sub(
            r"\s*\(official\s*(music\s*)?video\s*(hd|4k)?\)",
            "",
            title,
            flags=re.IGNORECASE,
        ).strip()
        clean_title = re.sub(
            r"\s*\[official\s*(music\s*)?video\s*\]",
            "",
            clean_title,
            flags=re.IGNORECASE,
        ).strip()

        id_data = item.get("id", {})
        video_id = str(id_data.get("videoId", "")).strip() if isinstance(id_data, dict) else ""

        thumbnails = snippet.get("thumbnails", {})
        cover_url = None
        if isinstance(thumbnails, dict):
            high_thumb = thumbnails.get("high", {})
            if isinstance(high_thumb, dict):
                cover_url = str(high_thumb.get("url", "")).strip() or None

        parsed.append(
            CandidateTrack(
                title=clean_title or title,
                artist=channel,
                duration_ms=210000,
                score=rank_score(index, total) * weight,
                cover_url=cover_url,
                provider_track_id=video_id,
                rank_signals={"youtube_trending": index},
                source_tags={"youtube_trending_music", "youtube"},
                title_variants={title, clean_title} if clean_title != title else {title},
                artist_variants={channel},
            )
        )
    return parsed[:limit]


def fetch_soundcloud_rising(limit: int, weight: float) -> list[CandidateTrack]:
    client_id = os.environ.get("SOUNDCLOUD_CLIENT_ID", "").strip()
    if not client_id:
        raise ValueError("SOUNDCLOUD_CLIENT_ID not configured")

    api_url = "https://api.soundcloud.com/tracks"
    params = {
        "client_id": client_id,
        "limit": str(min(limit, 200)),
        "order": "hotness",
        "filter": "public",
    }
    req = Request(
        f"{api_url}?{urlencode(params)}",
        headers={"User-Agent": HOME_SOURCES_GENERATOR_UA},
    )
    with urlopen(req, timeout=15) as response:
        payload = json.loads(response.read().decode("utf-8"))

    if not isinstance(payload, list):
        raise ValueError("Unexpected SoundCloud API payload.")

    parsed: list[CandidateTrack] = []
    total = max(len(payload), 1)
    for index, track in enumerate(payload, start=1):
        if not isinstance(track, dict):
            continue
        title = str(track.get("title", "")).strip()
        user_data = track.get("user", {})
        artist = str(user_data.get("username", "")).strip() if isinstance(user_data, dict) else ""
        if not title or not artist:
            continue

        duration_ms = safe_int(track.get("duration")) or 210000
        cover_url = str(track.get("artwork_url", "")).strip() or None
        if cover_url:
            cover_url = cover_url.replace("-large", "-t500x500")
        sc_id = str(track.get("id", "")).strip()
        permalink = str(track.get("permalink_url", "")).strip()

        parsed.append(
            CandidateTrack(
                title=title,
                artist=artist,
                duration_ms=duration_ms,
                score=rank_score(index, total) * weight,
                cover_url=cover_url,
                audio_url=permalink or None,
                audio_provider="soundcloud" if permalink else None,
                provider_track_id=sc_id,
                rank_signals={"soundcloud_rising": index},
                source_tags={"soundcloud_rising", "soundcloud"},
                title_variants={title},
                artist_variants={artist},
            )
        )
    return parsed[:limit]


def parse_lastfm_tracks(
    rows: list[dict[str, Any]],
    source_label: str,
    weight: float,
    limit: int,
) -> list[CandidateTrack]:
    parsed: list[CandidateTrack] = []
    for index, row in enumerate(rows, start=1):
        title = str(row.get("name", "")).strip()
        artist_data = row.get("artist", {})
        artist = str(artist_data.get("name", "")).strip() if isinstance(artist_data, dict) else str(artist_data).strip()
        if not title or not artist:
            continue

        duration_seconds = safe_int(row.get("duration"))
        cover_url = extract_lastfm_image(row.get("image", []))
        parsed.append(
            CandidateTrack(
                title=title,
                artist=artist,
                duration_ms=clamp_duration_ms(
                    duration_seconds * 1000 if duration_seconds else 210000
                ),
                score=rank_score(index, limit) * weight,
                cover_url=cover_url,
                rank_signals={source_label: index},
                source_tags={source_label},
                title_variants={title},
                artist_variants={artist},
            )
        )
    return parsed


def parse_audius_tracks(
    rows: list[dict[str, Any]],
    source_label: str,
    weight: float,
    limit: int,
) -> list[CandidateTrack]:
    parsed: list[CandidateTrack] = []
    total = max(limit, len(rows), 1)
    for index, row in enumerate(rows, start=1):
        candidate = candidate_from_audius_row(
            row=row,
            score=rank_score(index, total) * weight,
            source_label=source_label,
        )
        if candidate is not None:
            parsed.append(candidate)
    return parsed


def candidate_from_audius_row(
    row: dict[str, Any],
    score: float,
    source_label: str,
) -> CandidateTrack | None:
    track_id = str(row.get("id", "")).strip()
    raw_title = str(row.get("title", "")).strip()
    uploader = extract_audius_uploader_name(row)
    if not track_id or not raw_title:
        return None

    title, artist = infer_audius_title_artist(raw_title, uploader)
    if not title or not artist:
        return None

    duration_seconds = safe_int(row.get("duration"))
    cover_url = extract_audius_artwork_url(row.get("artwork"))
    title_variants = {raw_title, title}
    artist_variants = {artist}
    if uploader:
        artist_variants.add(uploader)
    is_streamable = bool(row.get("is_streamable", True)) and bool(
        row.get("is_available", True)
    )

    return CandidateTrack(
        title=title,
        artist=artist,
        duration_ms=clamp_duration_ms(duration_seconds * 1000 if duration_seconds else 210000),
        score=score,
        audio_url=audius_stream_endpoint(track_id) if is_streamable else None,
        audio_provider="audius" if is_streamable else None,
        provider_track_id=track_id if is_streamable else None,
        cover_url=cover_url,
        rank_signals={source_label: safe_int(row.get("play_count")) or 0},
        source_tags={source_label, "audius"},
        title_variants={item for item in title_variants if item},
        artist_variants={item for item in artist_variants if item},
    )


def resolve_playable_sources(
    station: dict[str, Any],
    merged_candidates: dict[str, CandidateTrack],
) -> list[dict[str, Any]]:
    station = _resolve_home_station_config(station)
    audius_cfg = station.get("audius", {})
    candidate_resolution_limit = int(audius_cfg.get("candidate_resolution_limit", 96))
    search_limit = int(audius_cfg.get("search_limit", 8))
    min_score = int(audius_cfg.get("resolution_min_score", 82))

    if candidate_resolution_limit <= 0:
        return [
            {
                "source": "audius_match",
                "status": "disabled",
                "scanned_count": 0,
                "resolved_count": 0,
                "playable_count": count_candidate_audio(merged_candidates.values()),
            }
        ]

    unresolved = [
        item
        for item in rank_candidates(merged_candidates.values())
        if not item.audio_url
    ]
    scanned = 0
    resolved = 0
    errors = 0

    for candidate in unresolved:
        if scanned >= candidate_resolution_limit:
            break
        scanned += 1
        try:
            match = resolve_candidate_with_audius(
                candidate=candidate,
                search_limit=search_limit,
                min_score=min_score,
            )
        except (HTTPError, URLError, TimeoutError, ValueError, RemoteDisconnected):
            errors += 1
            continue

        if match is None:
            continue

        candidate.audio_url = match.audio_url
        candidate.audio_provider = match.audio_provider
        candidate.provider_track_id = match.provider_track_id
        candidate.cover_url = candidate.cover_url or match.cover_url
        candidate.source_tags.update(match.source_tags)
        candidate.title_variants.update(match.title_variants)
        candidate.artist_variants.update(match.artist_variants)
        resolved += 1

    status = "ok"
    if errors > 0 and resolved > 0:
        status = f"partial:{errors}_errors"
    elif errors > 0:
        status = f"error:{errors}_errors"

    return [
        {
            "source": "audius_match",
            "status": status,
            "scanned_count": scanned,
            "resolved_count": resolved,
            "playable_count": count_candidate_audio(merged_candidates.values()),
        }
    ]


def resolve_candidate_with_audius(
    candidate: CandidateTrack,
    search_limit: int,
    min_score: int,
) -> CandidateTrack | None:
    payload = fetch_json(
        f"{AUDIUS_API_BASE}/tracks/search",
        {
            "query": f"{candidate.title} {candidate.artist}".strip(),
            "limit": str(search_limit),
        },
        timeout=15,
    )
    rows = payload.get("data", [])
    if not isinstance(rows, list):
        raise ValueError("Unexpected Audius search payload.")

    best_match: CandidateTrack | None = None
    best_score = -9999
    for row in rows:
        if not isinstance(row, dict):
            continue
        matched = candidate_from_audius_row(
            row=row,
            score=0.0,
            source_label="audius_match",
        )
        if matched is None:
            continue
        score = score_audius_candidate_match(
            candidate=candidate,
            matched=matched,
            raw_row=row,
        )
        if score > best_score:
            best_score = score
            best_match = matched

    if best_match is None or best_score < min_score:
        return None
    return best_match


def score_audius_candidate_match(
    candidate: CandidateTrack,
    matched: CandidateTrack,
    raw_row: dict[str, Any],
) -> int:
    candidate_title_key = normalize_text(candidate.title)
    candidate_artist_key = normalize_text(candidate.artist)
    matched_title_key = normalize_text(matched.title)
    matched_artist_key = normalize_text(matched.artist)
    raw_title_key = normalize_text(str(raw_row.get("title", "")))
    uploader_key = normalize_text(extract_audius_uploader_name(raw_row))

    score = 0
    score += string_match_score(candidate_title_key, matched_title_key, exact=60, partial=28)
    if score < 24:
        score += string_match_score(candidate_title_key, raw_title_key, exact=40, partial=18)

    score += max(
        string_match_score(candidate_artist_key, matched_artist_key, exact=44, partial=18),
        string_match_score(candidate_artist_key, uploader_key, exact=18, partial=8),
    )

    if candidate.duration_ms > 0 and matched.duration_ms > 0:
        delta_seconds = abs(candidate.duration_ms - matched.duration_ms) / 1000
        if delta_seconds <= 2:
            score += 18
        elif delta_seconds <= 5:
            score += 12
        elif delta_seconds <= 10:
            score += 6

    if not bool(raw_row.get("is_streamable", True)):
        score -= 1000
    if not bool(raw_row.get("is_available", True)):
        score -= 1000

    score -= variant_penalty(
        source_title=str(raw_row.get("title", "")),
        requested_title=candidate.title,
    )
    return score


def merge_candidates(
    merged: dict[str, CandidateTrack],
    incoming: list[CandidateTrack],
) -> None:
    for candidate in incoming:
        key = track_identity(candidate)
        existing = merged.get(key)
        if existing is None:
            merged[key] = candidate
            continue

        existing.score += candidate.score
        existing.source_tags.update(candidate.source_tags)
        existing.title_variants.update(candidate.title_variants)
        existing.artist_variants.update(candidate.artist_variants)
        existing.rank_signals.update(candidate.rank_signals)

        if not existing.album and candidate.album:
            existing.album = candidate.album
        if existing.duration_ms == 210000 and candidate.duration_ms != 210000:
            existing.duration_ms = candidate.duration_ms
        if not existing.audio_url and candidate.audio_url:
            existing.audio_url = candidate.audio_url
        if not existing.audio_provider and candidate.audio_provider:
            existing.audio_provider = candidate.audio_provider
        if not existing.provider_track_id and candidate.provider_track_id:
            existing.provider_track_id = candidate.provider_track_id
        if not existing.cover_url and candidate.cover_url:
            existing.cover_url = candidate.cover_url
        if not existing.isrc and candidate.isrc:
            existing.isrc = candidate.isrc


def rank_score(rank: int, limit: int) -> float:
    normalized = (limit - rank + 1) / max(limit, 1)
    return normalized ** 1.35


def string_match_score(left: str, right: str, *, exact: int, partial: int) -> int:
    if not left or not right:
        return 0
    if left == right:
        return exact
    if left in right or right in left:
        return partial
    return token_overlap_score(left, right)


def token_overlap_score(left: str, right: str) -> int:
    left_tokens = set(left.split())
    right_tokens = set(right.split())
    if not left_tokens or not right_tokens:
        return 0
    overlap = len(left_tokens & right_tokens) / max(len(left_tokens), len(right_tokens))
    if overlap >= 0.8:
        return 14
    if overlap >= 0.55:
        return 8
    return 0


def variant_penalty(source_title: str, requested_title: str) -> int:
    source_variants = detect_variant_keywords(source_title)
    requested_variants = detect_variant_keywords(requested_title)
    extra = source_variants - requested_variants
    if not extra:
        return 0
    if len(extra) == 1:
        return 28
    return 40


def detect_variant_keywords(value: str) -> set[str]:
    normalized = normalize_text(value)
    detected: set[str] = set()
    for keyword in AUDIO_VARIANT_KEYWORDS:
        keyword_key = normalize_text(keyword)
        if keyword_key and keyword_key in normalized:
            detected.add(keyword_key)
    return detected


def extract_lastfm_image(rows: Any) -> str | None:
    if not isinstance(rows, list):
        return None
    for row in reversed(rows):
        if isinstance(row, dict):
            text = str(row.get("#text", "")).strip()
            if text:
                return text
    return None


def extract_audius_uploader_name(row: dict[str, Any]) -> str:
    user = row.get("user", {})
    if isinstance(user, dict):
        return str(user.get("name", "")).strip()
    return ""


def infer_audius_title_artist(raw_title: str, uploader: str) -> tuple[str, str]:
    title = raw_title.strip()
    artist = uploader.strip()
    if " - " not in title:
        return title, artist or "Unknown Artist"

    left, right = [part.strip() for part in title.split(" - ", maxsplit=1)]
    uploader_key = normalize_text(uploader)
    left_key = normalize_text(left)

    should_split = False
    if uploader_key and (uploader_key in left_key or left_key in uploader_key):
        should_split = True
    if "," in left or "&" in left:
        should_split = True

    if should_split and left and right:
        return right, left
    return title, artist or "Unknown Artist"


def extract_audius_artwork_url(value: Any) -> str | None:
    if not isinstance(value, dict):
        return None
    for key in ("1000x1000", "480x480", "150x150"):
        text = str(value.get(key, "")).strip()
        if text:
            return text
    return None


def audius_stream_endpoint(track_id: str) -> str:
    return f"{AUDIUS_API_BASE}/tracks/{quote(track_id, safe='')}/stream"


def count_candidate_audio(candidates: Any) -> int:
    return sum(1 for candidate in candidates if getattr(candidate, "audio_url", None))
