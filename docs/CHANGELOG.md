# Changelog

All notable changes to the LinkedIn Data Ingestion Engine (`social-pulse-ingest` + V1 pipeline) are documented here.

## [0.4.0] - 2026-12-15 (Multi-Branch Architecture, Bright Data & High-Volume Ceilings)
### Added
- **Multi-Branch Provider Config & Router (`configs/providers.yaml`, `core/router.py`):** Separated `sustainable` recurring providers (`brightdata_posts`, `apify_profile`, `serpapi_xray`) from `burst` trials (`datamagnet_activity`), with SQLite `vendor_usage` tracking and automatic failover.
- **Bright Data Posts Adapter (`adapters/brightdata.py`):** Implemented REST v3 batch trigger/poll/download (`gd_lyy3tktm25m4avu764`, `auto_create_zones=False` behavior), item-by-item poison-pill isolation, and `/in/` profile batch filtering.
- **SerpAPI X-Ray Seed Discovery (`pulse discover-seeds`):** Added `adapters/serpapi_xray.py` (`10x` seed yield per SERP call).
- **Zero-Cost Snowballing (`pulse snowball` & `--snowball`):** Automatically promotes reposted/mentioned LinkedIn authors from `raw_posts` into `seed_entities` at `$0` API cost.
- **Monotonic SQLite `UPSERT` & Attribution Report:** Added additive `source_vendor`/`provider_branch`/`first_seen_vendor`/`last_updated_vendor` columns, `MAX()` engagement protection, `provider_attribution_report.json`, and `--include-provenance`.
- **Raised Ingestion Ceilings:** Raised `pulse harvest` defaults to `mode=backfill`, `max_pages=10`, `max_posts=100`, `max_credits=4900.0`, `batch_size=25`.
- **Docs Organization:** Moved all documentation `.md` files (except `README.md`) into `docs/`.

## [0.3.0] - 2026-12-15 (Phase 2: Harvest & Silver Export)
### Added
- **Resumable Harvester (`pulse harvest`):** Added `src/pulse_ingest/pipelines/harvest.py` supporting `delta` and `backfill` modes, `auto` provider routing (companies -> `datamagnet`, persons -> `apify`), pinned-post/3-known-ID stop watermarks, `--max-credits` & 5-error circuit breakers, and automatic `weekly`/`quarterly` seed cadence updates.
- **Silver Hygiene & Exporter (`pulse export-silver`):** Added `core/hygiene.py`, `core/icp_scorer.py`, `core/exporter.py`, and `pipelines/export_silver.py` to transform Bronze SQLite posts into the frozen 18-column Silver CSV (`QUOTE_ALL` + `.pending.csv` fallback), JSON, Parquet, and `junk_posts.csv` with round-trip row-count verification.
- **Phase 2 Tests:** Added `tests/test_phase2_harvest_and_silver.py` (`36/36` total tests passing).

## [0.2.2] - 2026-12-15
### Changed
- **RapidAPI adapter (`RapidAPIFreshAdapter`):** Made host, endpoints, and parameter mode configurable via `.env` (`RAPIDAPI_HOST`, `RAPIDAPI_PROFILE_ENDPOINT`, `RAPIDAPI_COMPANY_ENDPOINT`, `RAPIDAPI_PARAM_MODE`), defaulting to `real-time-linkedin-scraper.p.rapidapi.com` with `username` slug mode and keeping `fresh-linkedin-profile-data.p.rapidapi.com` auto-detection.
- **Git hygiene:** Untracked `src/social_pulse_ingest.egg-info/` and added `*.egg-info/`, `.pytest_cache/`, and `build/` to `.gitignore`.
- **Documentation:** Updated `README.md` to reflect both the V2 `pulse` CLI and V1 SerpAPI seed-discovery/enrichment workflows.

## [0.2.1] - 2026-12-15
### Fixed
- **Datamagnet company feed parsing (`DatamagnetAdapter`):** Mapped Datamagnet's actual `message` array, `cursor`, `credit_used`, `created_at`, `author` object, `reactions` count list, and `urn:li:activity:<id>` URLs (discovered by inspecting Bronze raw JSON responses).
- **Snowflake URN colon extraction (`extract_post_id`):** Updated URL regex to match both hyphen (`activity-123`) and colon (`urn:li:activity:123`) LinkedIn URN formats.
- **Snowflake drift threshold:** Raised `timestamp_drift` warning threshold from `2h` to `24h` to avoid false-positive warnings from provider timezone offsets.

### Added
- **Per-seed & per-provider contribution logging:** `pulse benchmark` now logs exact `fetched`, `inserted`, and `updated` counts per `entity_id` (`source`) and per provider, and persists `per_seed` breakdowns in `outputs/bronze/run_audits/*.json`.
- **Expanded curated seed registry (`configs/seed_sources.yaml`):** Added top AI, B2B, and media entities (`Google`, `OpenAI`, `Microsoft`, `NVIDIA`, `Salesforce`, `McKinsey & Company`, `Forbes`, `World Economic Forum`).
- **`CHANGELOG.md`:** Added ongoing project changelog.

## [0.2.0] - 2026-12-15 (Phase 1 Foundation)
### Added
- **`social-pulse-ingest` (`pulse` CLI) package:** Scaffolded `pyproject.toml`, `src/pulse_ingest/`, `configs/`, and `tests/`.
- **SQLite WAL Bronze state (`outputs/bronze/v2_state.sqlite`):** Added `seed_entities`, `raw_posts` (with `platform` and `author_name`/`author_profile_url`/`author_headline` snapshots), and `fetch_runs` ledger.
- **Core utilities:** Empirically verified LinkedIn Snowflake UTC decoder (`int(post_id) >> 22`), `NFKC` Unicode folding, `RunAudit` JSON reports, and `outputs/bronze/pulse.log`.
- **Provider adapters & CLI:** Implemented `DatamagnetAdapter`, `RapidAPIFreshAdapter`, and `ApifyProfileAdapter` (`harvestapi~linkedin-profile-posts`), plus `pulse bootstrap`, `pulse benchmark`, and `pulse status`.

## [0.1.0] - 2026-12-08 (V1 Hardened POC)
### Added & Fixed
- Switched V1 Stage 2 default actor to `apimaestro~linkedin-post-detail` with `--fallback-actor-id` auto-switching and Apify run-log tailing.
- Fixed `VP/SVP` vs. `C-Suite/Founder` seniority regex precedence, `pd.read_csv` 19-digit `post_id` string typing, `repost_with_thoughts` empty-text fallback, and `OR` parentheses in Stage 1 SerpAPI queries.
- Added atomic writes with `.pending.csv` Excel lock fallback and populated `outputs/` with 75 Stage 1 candidates and 23 clean Stage 2 posts.
