from __future__ import annotations

import json
import os
import re
import sys
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from urllib.error import URLError

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = ROOT / "scripts"
sys.path.insert(0, str(SCRIPTS_DIR))

import build_hits as hits  # noqa: E402
import build_home as home  # noqa: E402

SCHEMA_DIR = ROOT / "schema"
LATEST_SCHEMA = json.loads((SCHEMA_DIR / "latest.schema.json").read_text(encoding="utf-8"))
SCHEDULE_SCHEMA = json.loads((SCHEMA_DIR / "daily_schedule.schema.json").read_text(encoding="utf-8"))


def assert_matches_json_schema_subset(
    test_case: unittest.TestCase,
    payload: dict,
    schema: dict,
) -> None:
    """Validate required fields and declared property types against repository JSON schemas."""
    type_map = {
        "object": dict,
        "array": list,
        "string": str,
        "integer": int,
        "boolean": bool,
        "null": type(None),
    }
    for key in schema.get("required", []):
        test_case.assertIn(key, payload, f"Missing required key {key!r}")

    for prop, prop_spec in schema.get("properties", {}).items():
        if prop not in payload:
            continue
        expected = prop_spec.get("type")
        if expected is None:
            continue
        expected_list = expected if isinstance(expected, list) else [expected]
        allowed_types = tuple(type_map[name] for name in expected_list)
        value = payload[prop]
        if isinstance(value, bool) and int in allowed_types and bool not in allowed_types:
            test_case.fail(f"Property {prop!r} expected {expected_list}, got bool")
        test_case.assertIsInstance(
            value,
            allowed_types,
            f"Property {prop!r} expected {expected_list}, got {type(value).__name__}",
        )
        if prop == "tracks" and "items" in prop_spec:
            item_props = prop_spec["items"].get("properties", {})
            for idx, item in enumerate(value):
                for sub_prop, sub_spec in item_props.items():
                    if sub_prop not in item:
                        continue
                    sub_expected = sub_spec.get("type")
                    sub_list = sub_expected if isinstance(sub_expected, list) else [sub_expected]
                    sub_types = tuple(type_map[name] for name in sub_list)
                    test_case.assertIsInstance(
                        item[sub_prop],
                        sub_types,
                        f"tracks[{idx}].{sub_prop} expected {sub_list}, got {type(item[sub_prop]).__name__}",
                    )


class BuildHitsRadioTest(unittest.TestCase):
    def test_zero_audius_in_radio_code_config_and_seed(self) -> None:
        for rel_path in (
            "scripts/build_hits.py",
            "config/station.json",
            "data/radio_curated_seed.json",
        ):
            raw = (ROOT / rel_path).read_text(encoding="utf-8")
            self.assertNotIn(
                "audius",
                raw.lower(),
                f"{rel_path} must contain zero Audius references",
            )
            self.assertNotIn("playable_only", raw.lower())

    def test_prism_radio_v1_golden_cross_platform_vectors(self) -> None:
        """Bit-exact parity with PRISM-RADIO-V1-SPEC.md §5 (Swift / Kotlin / C#)."""
        seed = hits.load_json(hits.CURATED_SEED_PATH)
        hits.validate_radio_catalog(seed)
        self.assertEqual(len(seed["tracks"]), 206)

        vectors = [
            ("curated-fm", 0x3CDBB6DF07048C0D, 0xCA2795A48E2CBA56, 0xA41627672F43843B, 0xA4D6E250EFB51151, 339),
            ("cpop-fm", 0x5086F05D7C359365, 0x96428A1394C55A2B, 0x586D7FA05161512E, 0x1F55E63B8A604A69, 329),
            ("western-fm", 0xD544439962B28449, 0xCAE6EA898C1FA627, 0x6475DE094367DBC6, 0x51526E448EEAAE12, 351),
            ("night-citypop-fm", 0x03B2486AD2E5742E, 0x2091E134EBCE752C, 0x62A5E1EEBD9FF255, 0xAFA89448D2C6A0F9, 337),
        ]

        self.assertEqual(hits.fnv1a_64(""), 0xCBF29CE484222325)
        for ch_id, expected_seed, s0, s1, s2, expected_slots in vectors:
            computed = hits.fnv1a_64(f"{ch_id}:2026-12-21")
            self.assertEqual(computed, expected_seed)
            rng = hits.SplitMix64(computed)
            self.assertEqual(rng.next_u64(), s0)
            self.assertEqual(rng.next_u64(), s1)
            self.assertEqual(rng.next_u64(), s2)

            programs = hits.generate_prism_radio_schedule(seed, ch_id, "2026-12-21", utc_day_aligned=False)
            self.assertEqual(len(programs), expected_slots)
            artists = [hits.normalize_radio_artist(p["track"]["artist"]) for p in programs]
            for idx, artist in enumerate(artists):
                for prev in range(max(0, idx - 3), idx):
                    self.assertNotEqual(artist, artists[prev], f"Artist spacing violated on {ch_id} at {idx}")

        curated = hits.generate_prism_radio_schedule(seed, "curated-fm", "2026-12-21", utc_day_aligned=False)
        self.assertEqual(
            [p["track"]["id"] for p in curated[:5]],
            [
                "cpop-eason-tuofeilun",
                "cpop-jjlin-tashuo",
                "cpop-davidtao-liusha",
                "west-cas-apocalypse",
                "night-utada-first-love",
            ],
        )
        self.assertEqual(curated[81]["track"]["id"], "west-bruno-locked-out-of-heaven")
        self.assertEqual(curated[162]["track"]["id"], "cpop-jay-feng")
        self.assertEqual(curated[257]["track"]["id"], "night-anri-remember-summer-days")
        self.assertEqual(curated[318]["track"]["id"], "west-bruno-leave-the-door-open")

    def test_offline_deterministic_generation_and_schema_compliance(self) -> None:
        with TemporaryDirectory() as tmp:
            sandbox = Path(tmp)
            radio_out = sandbox / "radio" / "radio-catalog-v1.json"
            schedules_dir = sandbox / "schedules"
            latest_out = sandbox / "latest.json"

            station = hits.load_json(hits.CONFIG_PATH)

            fixed_now = datetime(2026, 12, 21, 23, 30, 0, tzinfo=timezone.utc)

            def run_once() -> tuple[bytes, dict, dict]:
                with (
                    patch.object(hits, "load_json", side_effect=lambda p: station if p == hits.CONFIG_PATH else json.loads(Path(p).read_text(encoding="utf-8"))),
                    patch.object(hits, "RADIO_CATALOG_PATH", radio_out),
                    patch.object(hits, "SCHEDULES_DIR", schedules_dir),
                    patch.object(hits, "LATEST_PATH", latest_out),
                    patch.object(hits, "now_utc", return_value=fixed_now),
                    patch.object(hits, "fetch_json", side_effect=URLError("offline")),
                    patch.dict(os.environ, {"TARGET_DATE": "2026-12-22"}, clear=False),
                ):
                    hits.main()
                raw_catalog = radio_out.read_bytes()
                schedule_obj = json.loads((schedules_dir / "2026-12-22.json").read_text(encoding="utf-8"))
                latest_obj = json.loads(latest_out.read_text(encoding="utf-8"))
                return raw_catalog, schedule_obj, latest_obj

            raw_a, sched_a, latest_a = run_once()
            raw_b, sched_b, latest_b = run_once()

            self.assertEqual(raw_a, raw_b, "Offline radio catalog output must be byte-deterministic")
            self.assertEqual(sched_a["tracks"], sched_b["tracks"], "Offline schedule tracks must be deterministic")
            self.assertEqual(latest_a, latest_b)

            # UTF-8 without BOM & LF line endings
            self.assertFalse(raw_a.startswith(b"\xef\xbb\xbf"), "radio-catalog-v1.json must not have UTF-8 BOM")
            self.assertNotIn(b"\r\n", raw_a, "radio-catalog-v1.json must use LF line endings")

            catalog_text = raw_a.decode("utf-8")
            self.assertNotIn("audius", catalog_text.lower())
            self.assertNotIn("http://", catalog_text.lower())
            self.assertNotIn("https://", catalog_text.lower())

            catalog = json.loads(catalog_text)
            self.assertEqual(
                list(catalog.keys()),
                ["schema_version", "schedule_algorithm", "timezone", "channels", "tracks"],
            )
            self.assertEqual(len(catalog["tracks"]), 206)
            self.assertEqual(
                [ch["id"] for ch in catalog["channels"]],
                ["curated-fm", "cpop-fm", "western-fm", "night-citypop-fm"],
            )
            hits.validate_radio_catalog(catalog)

            # Validate latest.json and schedule JSON against schemas
            assert_matches_json_schema_subset(self, latest_a, LATEST_SCHEMA)
            assert_matches_json_schema_subset(self, sched_a, SCHEDULE_SCHEMA)

            latest_text = json.dumps(latest_a, ensure_ascii=False)
            sched_text = json.dumps(sched_a, ensure_ascii=False)
            self.assertNotIn("audius", latest_text.lower())
            self.assertNotIn("audius", sched_text.lower())

            self.assertEqual(latest_a["generator_version"], "prismwave-hits/1.0.0")
            self.assertEqual(latest_a["generation_mode"], "curated_fm_hybrid")
            self.assertEqual(latest_a["off_air_windows"], [])
            self.assertEqual(
                latest_a["service_windows"],
                [{"label": "on_air", "start_at": "2026-12-22T00:00:00Z", "end_at": "2026-12-23T00:00:00Z"}],
            )
            self.assertEqual(
                latest_a["radio_catalog_url"],
                "https://raw.githubusercontent.com/shanbei2033/prismwave-hits/main/radio/radio-catalog-v1.json",
            )

            self.assertEqual(sched_a["generator_version"], "prismwave-hits/1.0.0")
            self.assertEqual(sched_a["generation_mode"], "curated_fm_hybrid")
            self.assertEqual(sched_a["off_air_windows"], [])
            self.assertGreater(len(sched_a["tracks"]), 300)
            self.assertEqual(sched_a["tracks"][0]["start_at"], "2026-12-22T00:00:00Z")
            self.assertEqual(sched_a["tracks"][-1]["end_at"], "2026-12-23T00:00:00Z")
            self.assertEqual(len(sched_a["reserve_tracks"]), 12)

            # Contiguous slots, prism-fm metadata, and strict 3-track artist spacing
            artists = []
            for idx, item in enumerate(sched_a["tracks"]):
                self.assertEqual(item["audio_provider"], "prism-fm")
                self.assertIsNone(item["audio_url"])
                self.assertTrue(item["provider_track_id"])
                if idx > 0:
                    self.assertEqual(sched_a["tracks"][idx - 1]["end_at"], item["start_at"])
                artists.append(hits.normalize_radio_artist(item["artist"]))

            for idx, artist in enumerate(artists):
                for prev in range(max(0, idx - 3), idx):
                    self.assertNotEqual(
                        artist,
                        artists[prev],
                        f"Artist spacing < 3 at slot {idx + 1} ({artist})",
                    )

    def test_live_chart_filtering_dedup_and_bucket_caps(self) -> None:
        junk_titles = [
            "Hit Song (Remix)",
            "Fast Track [Nightcore]",
            "Viral Song (Sped Up)",
            "Moody Song (Slowed + Reverb)",
            "Classic Ballad - Karaoke Version",
            "Beat Drop (Instrumental)",
            "Early Sketch (Demo)",
            "Midnight Voicemail",
            "Pop Mashup 2026",
            "Club Bootleg",
            "Summer DJ Mix",
            "Anthem (Live at Wembley)",
            "Vocal Acapella",
            "Space 8D Audio",
            "Old Ringtone",
            "Untitled",
            "Short Interlude",
            "Album Intro",
            "Album Outro",
            "Comedy Skit",
            "情歌 (伴奏)",
            "晚风 纯音乐",
        ]

        # Build mocked responses for all live chart endpoints
        def make_itunes_entries(items: list[tuple[str, str, str]]) -> dict:
            return {
                "feed": {
                    "entry": [
                        {
                            "im:name": {"label": title},
                            "im:artist": {"label": artist},
                            "im:collection": {"im:name": {"label": album}},
                            "im:image": [
                                {"label": "https://img.example/170x170bb.png"},
                            ],
                        }
                        for title, artist, album in items
                    ]
                }
            }

        def make_deezer_rows(items: list[tuple[str, str, str, int | None]]) -> dict:
            rows = []
            for title, artist, album, dur_s in items:
                row = {
                    "title": title,
                    "artist": {"name": artist},
                    "album": {"title": album, "cover_xl": "https://dz.example/cover_xl.jpg"},
                }
                if dur_s is not None:
                    row["duration"] = dur_s
                rows.append(row)
            return {"data": rows}

        def make_netease_rows(items: list[tuple[str, str, str, int | None]]) -> dict:
            tracks = []
            for title, artist, album, dur_ms in items:
                row = {
                    "name": title,
                    "ar": [{"name": artist}],
                    "al": {"name": album, "picUrl": "http://p1.music.126.net/cover.jpg"},
                }
                if dur_ms is not None:
                    row["dt"] = dur_ms
                tracks.append(row)
            return {"code": 200, "playlist": {"tracks": tracks}}

        cpop_hk = [
            ("K歌之王", "陈奕迅", "打得火热"),  # Duplicate of curated seed -> must be skipped!
            ("", "周深", "Missing Title"),
            ("Missing Artist", "", "Album"),
            *((t, f"Junk CPop {i}", "Junk") for i, t in enumerate(junk_titles[:11])),
            *((f"粤语新歌 {i:02d}", f"港乐歌手 {i:02d}", "新专") for i in range(45)),
        ]
        cpop_tw = [
            ("粤语新歌 00", "港乐歌手 00", "新专"),  # Cross-source duplicate -> skipped!
            *((f"华语热歌 {i:02d}", f"华语歌手 {i:02d}", "热专") for i in range(45)),
        ]
        netease_hot = [
            ("短曲", "测试歌手", "单曲", 45_000),   # Too short -> rejected!
            ("边界短曲", "测试歌手3", "单曲", 169_999),  # < 170_000ms -> rejected per PRISM-RADIO-V1-SPEC!
            ("超长混音", "测试歌手2", "单曲", 500_000),  # Too long -> rejected!
            ("十年", "陈奕迅", "黑白灰", 205_000),  # Duplicate of curated seed -> skipped!
            ("网易热歌 01", "网易歌手 01", "专辑", 232_000),
            ("网易热歌 02", "网易歌手 02", "专辑", None),  # Omitted duration -> defaults 210_000
            ("边界合规曲", "测试歌手4", "单曲", 170_000),  # Exactly 170_000ms -> accepted!
        ]
        netease_new = [
            *((f"网易新歌 {i:02d}", f"新歌歌手 {i:02d}", "新专", 215_000) for i in range(25)),
        ]
        western_us = [
            ("Blinding Lights", "The Weeknd", "After Hours"),  # Curated seed dup -> skipped!
            ("Demons", "Imagine Dragons", "Night Visions"),    # Legit title containing 'demo' -> MUST PASS!
            ("Introvert", "Little Simz", "Sometimes I Might Be Introvert"),  # Legit 'intro' prefix -> MUST PASS!
            ("Stayin' Alive", "Bee Gees", "Saturday Night Fever"),           # Legit 'live' -> MUST PASS!
            *((t, f"Junk West {i}", "Junk") for i, t in enumerate(junk_titles[11:])),
            *((f"US Chart Hit {i:02d}", f"US Artist {i:02d}", "US Album") for i in range(40)),
        ]
        western_au = [
            *((f"AU Chart Hit {i:02d}", f"AU Artist {i:02d}", "AU Album") for i in range(30)),
        ]
        western_ca = [
            *((f"CA Chart Hit {i:02d}", f"CA Artist {i:02d}", "CA Album") for i in range(25)),
        ]
        deezer_pop = [
            ("Short Skit", "DZ Artist", "Album", 95),         # 95s < 170s -> rejected!
            ("Too Short Track", "DZ Artist 3", "Album", 160), # 160s < 170s -> rejected!
            ("Marathon Set", "DZ Artist 2", "Album", 480),    # 480s > 420s -> rejected!
            ("Valid Pop Hit", "Pop Star", "Pop Album", 205),  # 205s -> accepted!
        ]
        deezer_alt = [
            *((f"Alt Hit {i:02d}", f"Alt Band {i:02d}", "Alt Album", 220) for i in range(20)),
        ]
        night_jp = [
            ("Plastic Love", "竹内まりや", "VARIETY"),  # Curated seed dup -> skipped!
            *((f"Tokyo Night {i:02d}", f"JP Artist {i:02d}", "Night Album") for i in range(35)),
        ]
        night_kr = [
            *((f"Seoul Midnight {i:02d}", f"KR Artist {i:02d}", "KR Album") for i in range(25)),
        ]
        deezer_rnb = [
            ("Velvet Midnight", "Soul Vocalist", "Velvet", 240),
            *((f"RnB Groove {i:02d}", f"RnB Singer {i:02d}", "Groove", 230) for i in range(20)),
        ]
        deezer_electro = [
            *((f"Electro Pulse {i:02d}", f"Electro Act {i:02d}", "Pulse", 210) for i in range(20)),
        ]

        def fake_fetch_json(base_url: str, params: dict | None = None, *, timeout: float = 8.0) -> dict:
            if "/cn/rss/" in base_url:
                return {"feed": {}}
            if "/hk/rss/" in base_url:
                return make_itunes_entries(cpop_hk)
            if "/tw/rss/" in base_url:
                return make_itunes_entries(cpop_tw)
            if "/us/rss/" in base_url:
                return make_itunes_entries(western_us)
            if "/gb/rss/" in base_url:
                raise URLError("simulated gb outage")
            if "/au/rss/" in base_url:
                return make_itunes_entries(western_au)
            if "/ca/rss/" in base_url:
                return make_itunes_entries(western_ca)
            if "/jp/rss/" in base_url:
                return make_itunes_entries(night_jp)
            if "/kr/rss/" in base_url:
                return make_itunes_entries(night_kr)
            if "/chart/132/" in base_url:
                return make_deezer_rows(deezer_pop)
            if "/chart/152/" in base_url:
                return {"data": []}
            if "/chart/85/" in base_url:
                return make_deezer_rows(deezer_alt)
            if "/chart/165/" in base_url:
                return make_deezer_rows(deezer_rnb)
            if "/chart/129/" in base_url:
                return {"data": []}
            if "/chart/113/" in base_url:
                return make_deezer_rows(deezer_electro)
            if "playlist/detail" in base_url:
                pid = (params or {}).get("id")
                if pid == "3778678":
                    return make_netease_rows(netease_hot)
                if pid == "3779629":
                    return make_netease_rows(netease_new)
                raise TimeoutError("simulated soaring timeout")
            raise AssertionError(f"Unexpected URL: {base_url}")

        station = hits.load_json(hits.CONFIG_PATH)
        with patch.object(hits, "fetch_json", side_effect=fake_fetch_json):
            catalog, track_meta, snapshot = hits.build_radio_catalog(station=station)

        hits.validate_radio_catalog(catalog)

        seed = hits.load_json(hits.CURATED_SEED_PATH)
        seed_count = len(seed["tracks"])
        live_tracks = catalog["tracks"][seed_count:]

        # Exact 50/50 caps: 78 cpop + 72 western + 56 night = 206 fresh live tracks -> 412 total
        cpop_live = [t for t in live_tracks if "cpop-fm" in t["channels"]]
        western_live = [t for t in live_tracks if "western-fm" in t["channels"]]
        night_live = [t for t in live_tracks if "night-citypop-fm" in t["channels"]]
        self.assertEqual(len(cpop_live), 78)
        self.assertEqual(len(western_live), 72)
        self.assertEqual(len(night_live), 56)
        self.assertEqual(len(live_tracks), 206)
        self.assertEqual(len(catalog["tracks"]), seed_count + 206)
        self.assertLess(len(json.dumps(catalog, ensure_ascii=False).encode("utf-8")), 512_000)

        live_titles = {t["title"] for t in live_tracks}
        for junk in junk_titles:
            self.assertNotIn(junk, live_titles, f"Junk title leaked into catalog: {junk}")
        self.assertNotIn("Short Skit", live_titles)
        self.assertNotIn("Too Short Track", live_titles)
        self.assertNotIn("Marathon Set", live_titles)
        self.assertNotIn("短曲", live_titles)
        self.assertNotIn("边界短曲", live_titles)
        self.assertNotIn("超长混音", live_titles)
        for track in catalog["tracks"]:
            self.assertGreaterEqual(track["duration_ms"], 170_000)
            self.assertLessEqual(track["duration_ms"], 420_000)

        # Legitimate non-junk tracks MUST survive
        self.assertIn("Demons", live_titles)
        self.assertIn("Introvert", live_titles)
        self.assertIn("Stayin' Alive", live_titles)
        self.assertIn("Valid Pop Hit", live_titles)
        self.assertIn("Velvet Midnight", live_titles)
        self.assertIn("网易热歌 01", live_titles)
        self.assertIn("网易热歌 02", live_titles)

        # Omitted duration defaulted to 210_000; explicit valid durations preserved
        by_title = {t["title"]: t for t in live_tracks}
        self.assertEqual(by_title["网易热歌 01"]["duration_ms"], 232_000)
        self.assertEqual(by_title["网易热歌 02"]["duration_ms"], 210_000)
        self.assertEqual(by_title["Valid Pop Hit"]["duration_ms"], 205_000)
        self.assertEqual(by_title["Velvet Midnight"]["duration_ms"], 240_000)
        self.assertEqual(by_title["Demons"]["duration_ms"], 210_000)

        # Deterministic live-{region}-{sha1_8} IDs and high-res cover metadata
        for track in live_tracks:
            self.assertRegex(track["id"], r"^live-[a-z0-9-]+-[0-9a-f]{8}$")
            self.assertEqual(
                track["id"],
                hits.build_live_track_id(
                    track["id"].removeprefix("live-").rsplit("-", maxsplit=1)[0],
                    track["title"],
                    track["artist"],
                ),
            )
            self.assertIn("curated-fm", track["channels"])

        # Cover URLs upgraded cleanly for schedule metadata, NEVER embedded in catalog JSON
        demons_id = by_title["Demons"]["id"]
        self.assertEqual(track_meta[demons_id]["cover_url"], "https://img.example/600x600bb.png")
        ne1_id = by_title["网易热歌 01"]["id"]
        self.assertEqual(track_meta[ne1_id]["cover_url"], "https://p1.music.126.net/cover.jpg")

        serialized_catalog = json.dumps(catalog, ensure_ascii=False)
        self.assertNotIn("http://", serialized_catalog.lower())
        self.assertNotIn("https://", serialized_catalog.lower())
        self.assertNotIn("audius", serialized_catalog.lower())

        # Partial failures recorded gracefully in source_snapshot
        statuses = {(row["source"], row.get("scope")): row["status"] for row in snapshot}
        self.assertEqual(statuses[("itunes_rss", "gb")], "error:URLError")
        self.assertEqual(statuses[("netease_playlist", "soaring")], "error:TimeoutError")

    def test_validate_radio_catalog_rejects_violations(self) -> None:
        seed = hits.load_json(hits.CURATED_SEED_PATH)

        bad_dup = json.loads(json.dumps(seed))
        bad_dup["tracks"].append(dict(bad_dup["tracks"][0]))
        with self.assertRaises(ValueError):
            hits.validate_radio_catalog(bad_dup)

        bad_url = json.loads(json.dumps(seed))
        bad_url["tracks"][0]["album"] = "https://bad.example/album"
        with self.assertRaises(ValueError):
            hits.validate_radio_catalog(bad_url)

        bad_dur = json.loads(json.dumps(seed))
        bad_dur["tracks"][0]["duration_ms"] = 169_999
        with self.assertRaises(ValueError):
            hits.validate_radio_catalog(bad_dur)

        bad_provider = json.loads(json.dumps(seed))
        bad_provider["tracks"][0]["album"] = "Audius Exclusives"
        with self.assertRaises(ValueError):
            hits.validate_radio_catalog(bad_provider)

    def test_home_module_imports_remain_intact(self) -> None:
        """Untouched scripts/build_home.py must keep importing legacy helpers cleanly."""
        self.assertTrue(callable(home.load_candidate_pool))
        self.assertTrue(callable(home.resolve_playable_sources))
        self.assertTrue(callable(home.audius_stream_endpoint))
        self.assertTrue(callable(home.fetch_json))
        self.assertTrue(callable(home.rank_candidates))


if __name__ == "__main__":
    unittest.main()
