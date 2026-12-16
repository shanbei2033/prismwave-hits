from __future__ import annotations

import json
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import build_home as home  # noqa: E402
from build_hits import CandidateTrack  # noqa: E402


GOOD_SNAPSHOT = [
    {"source": "deezer_chart", "status": "ok", "candidate_count": 100},
    {"source": "itunes_rss", "status": "ok", "candidate_count": 90},
]


def make_pool():
    pool = {}
    for index in range(245):
        track = CandidateTrack(
            title=f"Song {index:03d}",
            artist=f"Artist {index:03d}",
            album=f"Album {index:03d}",
            duration_ms=180000,
            score=1000 if index == 0 else 300 - index,
            cover_url=f"https://example.test/cover/{index}",
            source_tags={"deezer", "deezer_chart", "itunes", "itunes_rss"},
        )
        pool[str(index)] = track
    pool["duplicate-with-another-provider-key"] = pool["0"]
    return pool


def selected_tracks(payload):
    return home.payload_track_identities({"topPlaylist": payload["topPlaylist"]})


class BuildHomePublicationTest(unittest.TestCase):
    def setUp(self):
        sandbox = self.enterContext(TemporaryDirectory())
        self.folder = Path(sandbox) / "home"
        self.latest = self.folder / "latest_home.json"
        self.enterContext(patch.object(home, "HOME_DIR", self.folder))
        self.enterContext(patch.object(home, "LATEST_HOME_PATH", self.latest))
        self.enterContext(patch.object(home, "should_resolve_audio", return_value=False))
        self.enterContext(patch.object(home, "enrich_missing_metadata"))

    def archive(self, day):
        return self.folder / f"home_recommendations-{day}.json"

    def build(self, instant, snapshot=None, pool=None, *, overwrite=False):
        moment = datetime.fromisoformat(instant).astimezone(timezone.utc)
        pool = make_pool() if pool is None else pool
        snapshot = GOOD_SNAPSHOT if snapshot is None else snapshot
        with (
            patch.object(home, "now_utc", return_value=moment),
            patch.object(home, "load_candidate_pool", return_value=(pool, snapshot)) as fetch,
        ):
            home.main(overwrite_today=overwrite)
        return fetch

    def get_latest(self):
        return json.loads(self.latest.read_text())

    def test_repeated_hit_charts_but_channels_still_exclude_previous_home(self):
        self.build("2026-12-15T15:59:59+00:00")
        first = self.get_latest()
        self.build("2026-12-15T16:00:00+00:00")
        second = self.get_latest()
        self.assertEqual(first["editionDate"], "2026-12-15")
        self.assertEqual(second["editionDate"], "2026-12-16")
        self.assertEqual(second["generatedAtBeijing"], "2026-12-16T00:00:00+08:00")
        self.assertEqual(second["topPlaylist"]["subtitle"], "生成时间：2026-12-16 00:00（北京时间）")
        self.assertEqual(second["topPlaylist"]["id"], "daily-top-100")
        self.assertEqual(second["topPlaylist"]["title"]["zh-Hans"], "趋势")
        self.assertEqual(first["topPlaylist"]["tracks"][0]["title"], "Song 000")
        self.assertEqual(second["topPlaylist"]["tracks"][0]["title"], "Song 000")
        self.assertEqual(len(second["topPlaylist"]["tracks"]), 100)
        self.assertEqual(len(selected_tracks(second)), 100)
        self.assertGreater(second["rotationSnapshot"]["previousDayOverlapCount"], 0)
        self.assertEqual(second["rotationSnapshot"]["fallbackReuseCount"], 0)
        second_channels = home.payload_track_identities({"sections": second["sections"]})
        self.assertTrue(second_channels)
        self.assertFalse(home.payload_track_identities(first) & second_channels)

    def test_same_date_is_no_op_unless_explicitly_overwritten(self):
        self.build("2026-12-15T16:00:00+00:00")
        before = self.latest.read_bytes()
        fetch = self.build("2026-12-16T03:55:00+00:00")
        fetch.assert_not_called()
        self.assertEqual(self.latest.read_bytes(), before)
        self.assertEqual(self.archive("2026-12-16").read_bytes(), before)
        fetch = self.build("2026-12-16T03:55:00+00:00", overwrite=True)
        fetch.assert_called_once()
        self.assertEqual(self.get_latest()["generatedAtBeijing"], "2026-12-16T11:55:00+08:00")
        self.assertEqual(self.archive("2026-12-16").read_bytes(), self.latest.read_bytes())

    def test_same_day_archive_repairs_missing_or_older_latest_without_refetch(self):
        self.build("2026-12-14T16:00:00+00:00")
        yesterday = self.latest.read_bytes()
        self.build("2026-12-15T16:00:00+00:00")
        archive = self.archive("2026-12-16").read_bytes()
        for restore in (None, yesterday):
            if restore is None:
                self.latest.unlink()
            else:
                self.latest.write_bytes(restore)
            fetch = self.build("2026-12-16T03:55:00+00:00")
            fetch.assert_not_called()
            self.assertEqual(self.latest.read_bytes(), archive)
            self.assertEqual(self.archive("2026-12-16").read_bytes(), archive)

    def test_low_source_archive_is_not_promoted_when_latest_is_missing(self):
        self.build("2026-12-15T16:00:00+00:00")
        archive = self.archive("2026-12-16")
        archived = json.loads(archive.read_bytes())
        archived["sourceSnapshot"] = GOOD_SNAPSHOT[:1]
        home.write_json(archive, archived)
        self.latest.unlink()
        fetch = self.build("2026-12-16T03:55:00+00:00")
        fetch.assert_not_called()
        self.assertFalse(self.latest.exists())

    def test_older_archive_does_not_roll_back_latest(self):
        self.build("2026-12-16T16:00:00+00:00")
        newer = self.latest.read_bytes()
        self.build("2026-12-15T16:04:00+00:00", overwrite=True)
        self.assertTrue(self.archive("2026-12-16").is_file())
        self.assertEqual(self.latest.read_bytes(), newer)
        self.assertEqual(self.get_latest()["editionDate"], "2026-12-17")

    def test_source_guard_keeps_published_feed_even_for_forced_rebuild(self):
        self.build("2026-12-15T16:00:00+00:00")
        before = self.latest.read_bytes()
        degraded = [
            {"source": "itunes_rss", "status": "ok", "candidate_count": 97},
            {"source": "itunes_multi_country", "scope": "gb", "status": "ok", "candidate_count": 99},
            {"source": "audius_trending", "status": "error:HTTPError", "candidate_count": 0},
            {"source": "audius_trending_monthly", "status": "ok", "candidate_count": 100},
            {"source": "deezer_chart", "scope": "Rock", "status": "ok", "candidate_count": 100},
            {"source": "deezer_chart", "status": "ok", "candidate_count": 19},
            {"source": "deezer_search", "status": "ok", "candidate_count": 90},
        ]
        self.assertEqual(home.current_chart_provider_counts(degraded), {"iTunes": 99, "Deezer": 19})
        for instant, overwrite in (
            ("2026-12-16T06:00:00+00:00", True),
            ("2026-12-16T16:00:00+00:00", False),
        ):
            with self.subTest(instant=instant):
                with self.assertRaisesRegex(SystemExit, "Published files left unchanged"):
                    self.build(instant, degraded, overwrite=overwrite)
                self.assertEqual(self.latest.read_bytes(), before)
                self.assertEqual(self.archive("2026-12-16").read_bytes(), before)
                self.assertFalse(self.archive("2026-12-17").exists())

    def test_empty_and_short_chart_do_not_create_new_archive(self):
        self.build("2026-12-15T16:00:00+00:00")
        before = self.latest.read_bytes()
        for tracks, message in (({}, "zero candidates"), ({"one": make_pool()["0"]}, "Top 100")):
            with self.subTest(count=len(tracks)):
                with self.assertRaisesRegex(SystemExit, message):
                    self.build("2026-12-16T16:00:00+00:00", GOOD_SNAPSHOT, tracks)
                self.assertEqual(self.latest.read_bytes(), before)
                self.assertFalse(self.archive("2026-12-17").exists())


if __name__ == "__main__":
    unittest.main()
