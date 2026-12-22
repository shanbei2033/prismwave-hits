# PrismWave HITS

`prismwave-hits` publishes two independent public JSON feeds for PrismWave: the
**Trending / 趋势** home feed and the **HITS** radio schedule.

## Trending / 趋势

GitHub Actions schedules the home generator at **00:00 Asia/Shanghai** every day
(16:00 UTC the previous date). GitHub may start the job late; the feed shows the
actual generation time and uses the Beijing calendar date.

- Latest: [`home/latest_home.json`](https://raw.githubusercontent.com/shanbei2033/prismwave-hits/main/home/latest_home.json).
- Archive: `home/home_recommendations-YYYY-MM-DD.json`, using the Beijing date.
- The Top 100 allows popular tracks to chart on consecutive days. Within one
  edition, duplicate tracks are removed and artist spacing/limits still apply.
  The discovery sections continue to rotate previously featured tracks.
- Publication requires at least two independent current-chart services with
  at least 20 candidates each; regional feeds from the same service do not
  count separately. Monthly lists and metadata lookups do not count. If this
  check fails or fewer than 100 tracks qualify, the workflow stops and keeps
  the last published feed. Track metadata need not include a direct audio link.
- Schedule and manual runs do not replace an edition already published for
  that date unless an operator explicitly selects `overwrite_today`. An older
  edition can never replace a newer `latest_home.json`. If a publish stops
  after archiving, a rerun may restore the unchanged, qualifying archive
  to latest without regenerating it.

Local generation: `python scripts/build_home.py` (updates local JSON).
Use `python -m unittest discover -s tests -v` for offline tests.

## HITS radio

The radio generator runs daily via GitHub Actions with zero custom servers and zero API keys required. Editing either workflow or the home generator does not publish a radio edition; radio input changes and the scheduled/manual entry points publish fresh radio manifests.

- GitHub Actions builds the next UTC edition every day at `23:30 UTC` (`07:30 Asia/Shanghai`)
- Combines the canonical 206-track 4-channel curated backbone (`data/radio_curated_seed.json`) with best-effort daily live charts (Apple Music / iTunes RSS `cn`/`hk`/`tw`/`us`/`gb`/`au`/`ca`/`jp`/`kr`, Deezer Pop/Rock/Alternative/R&B/Jazz/Electronic charts, and optional NetEase Hot/Soaring/New playlists)
- Filters out non-radio junk variants (remixes, nightcore, sped up, slowed, karaoke, instrumental, demos, skits, etc.), deduplicates strictly by normalized `(title, artist)`, and targets a **50% curated classics / 50% daily live hits** mix (`206` curated + up to `206` fresh live hits: `78` C-Pop, `72` Western, `56` Night/JP/R&B)
- Runs the deterministic `prism-radio-v1` (FNV-1a-64 + SplitMix64 + 3-track artist spacing) algorithm to publish 24/7 continuous radio (`off_air_windows: []`)
- All tracks use `audio_provider: "prism-fm"` (`audio_url: null`, `provider_track_id: <track.id>`) so Windows, iOS, and Android clients resolve fast HQ streams locally on demand

## Published files

- `radio/radio-catalog-v1.json`
  - canonical `prism-radio-v1` 4-channel cloud catalog (`curated-fm`, `cpop-fm`, `western-fm`, `night-citypop-fm`) consumed by PrismWave Windows, PrismFlow iOS, and PrismFlow Android
- `latest.json`
  - entry manifest pointing clients to both the active daily schedule and `radio/radio-catalog-v1.json`
- `schedules/YYYY-MM-DD.json`
  - full 24-hour continuous schedule for one UTC edition (`curated-fm` pool, `off_air_windows: []`, optional HD `cover_url` hints)

## Raw endpoints

PrismWave / PrismFlow clients read:

- [radio/radio-catalog-v1.json](https://raw.githubusercontent.com/shanbei2033/prismwave-hits/main/radio/radio-catalog-v1.json)
- [latest.json](https://raw.githubusercontent.com/shanbei2033/prismwave-hits/main/latest.json)
- `https://raw.githubusercontent.com/shanbei2033/prismwave-hits/main/schedules/<UTC-date>.json`

## Local build & tests

```bash
python scripts/build_hits.py
python -m unittest discover -s tests -v
```

Optional environment variable:

- `TARGET_DATE=2026-12-22`
