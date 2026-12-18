# Changelog

All notable changes to the LinkedIn Data Ingestion Engine (`social-pulse-ingest` + V1 pipeline) are documented here.

## [0.4.1] - 2026-12-16 (Harvest Hardening, Snapshot Recovery & Conda Environment)
### Added
- **Bright Data Snapshot Recovery (`pulse recover-snapshots`):** Added `SnapshotTimeoutError`, `BrightDataPostsAdapter.fetch_snapshot()`, `outputs/bronze/pending_snapshots.json`, and `recover_pending_snapshots()` so timed-out Bright Data batches can be polled and ingested later at `$0` extra trigger cost (raised default `max_wait_s` from `300.0s` to `600.0s`, overridable via `BRIGHTDATA_MAX_WAIT_S`).
- **Uniform `dead_404` Seed Deactivation:** Added `BronzeStateDB.deactivate_seed()` across both Bright Data batch mode and per-entity providers (`apify`, `datamagnet`, `rapidapi`) so permanently dead `/in/` or `/company/` 404 seeds (with 0 valid posts) are marked `status='dead_404'` and excluded from future runs, while individual deleted `/posts/` URLs do not falsely deactivate active authors.
- **Unscraped-First Seed Ordering:** `BronzeStateDB.list_active_seeds()` now orders unscraped seeds (`last_scraped_at` empty) before already-scraped seeds across all providers, and `pulse harvest` logs the exact `unscraped` vs. `already_scraped` pool counts before starting.
- **Stage Artifact & Total Count Logging:** Added `log_stage_artifacts()` across every `pulse` command (`bootstrap`, `benchmark`, `discover-seeds`, `harvest`, `recover-snapshots`, `snowball`, `export-silver`) to print exact log file paths, audit JSON path, SQLite DB path, `total_posts_in_db`, and `SILVER EXPORT TOTALS` (`clean_csv_rows`, `junk_csv_rows`).
- **Conda Environment (`environment.yml`, `setup.ps1 -Conda`):** Added `pulse` Conda environment support so `pulse ...` can be invoked directly after `conda activate pulse`.
### Fixed
- **Windows `MAX_PATH` & Invalid `/posts/` Seed Filtering (`adapters/base.py`, `storage/state_db.py`):** Bounded `save_raw_bronze_json()` filenames with a SHA-256 suffix when `>80` chars to prevent `OSError: [Errno 22]` on long URLs, and automatically marked `auto_discovered` `/posts/` URL stubs as `status='invalid_post_url'` so `apify`/`datamagnet`/`rapidapi` only scrape real `/in/` and `/company/` seeds.
- **Per-Entity Progress Bar (`pipelines/harvest.py`):** Added the Rich `SpinnerColumn`/`BarColumn`/`TimeElapsedColumn` progress bar and `progress=i/N elapsed=...s` logging to per-entity providers (`apify`, `datamagnet`, `rapidapi`) matching Bright Data batch mode.
- **Isolated `latest_run.log` (`core/logging_utils.py`, `cli.py`):** Prevented `pytest` runs from overwriting `outputs/logs/latest_run.log`.
- **Quota-Exhaustion Failover & Graceful Shutdown (`adapters/base.py`, `pipelines/harvest.py`, `.env.example`):** Added `is_quota_error()` detection (`402`/`403`/`429`/quota messages) to immediately fail over to the next configured provider (or stop cleanly) without burning error-limit calls, wrapped `run_harvest()` in `try...finally` so partial SQLite state, run ledgers, and audit reports are always persisted on `Ctrl+C` or mid-run interruptions, and documented one-time/trial API presets in `.env.example`.
- **X-Ray Progress Bar & Serper.dev Support (`adapters/serpapi_xray.py`, `cli.py`):** Added Rich progress bar + elapsed-time logging to `pulse discover-seeds`, added `SerperXrayAdapter` (`POST https://google.serper.dev/search`, 2,500 one-time free queries) with `--provider auto|serper|serpapi`, and documented verified `SERPER_API_KEY`, `CRUSTDATA_API_KEY`, and `LINKEDIN_SCRAPER_API_KEY` endpoints in `.env.example`.
- **Isolated One-Time Burst Adapters (`adapters/crustdata.py`, `adapters/linkedin_scraper_api.py`, `pipelines/burst.py`, `cli.py`):** Added optional `pulse burst-crustdata` (Crustdata Social Post / Screener API) and `pulse enrich-posts-burst` (LinkedInScraperAPI for dormant V1 `/posts/` URLs) with Rich progress bars, quota-exhaustion stops, and `try...finally` persistence, completely decoupled from the core sustainable harvester.
- **API Auth/Config Diagnostics & Secret Redaction (`adapters/base.py`, `adapters/crustdata.py`, `adapters/linkedin_scraper_api.py`, `pipelines/harvest.py`, `pipelines/burst.py`):** Added `format_http_error()` (surfaces HTTP server JSON error bodies while redacting `api_key`/`token` query params) and `is_auth_or_config_error()` to immediately flag misconfigured keys, headers, or payloads (`401`, `invalid_request`, etc.) across all adapters, and fixed Crustdata `social_post/search` filter operator (`"type": "[.]"`).
- **Subtle URL & Quota-Regex Fixes (`adapters/base.py`, `storage/state_db.py`, `pipelines/burst.py`):** Fixed `is_quota_error()` regex so `402`/`403`/`429` inside 19-digit LinkedIn post IDs no longer trigger false quota stops, prevented `https://linkedin.com/https///...` double-prefixing in `upsert_raw_post()` (and auto-repaired existing rows on DB open), and marked 404 `item_not_found` posts as `dead_404` in `enrich-posts-burst`.
- **Single Unattended Orchestrator (`pulse run-all`) & RapidAPI 404 Guard (`cli.py`, `pipelines/harvest.py`):** Added `pulse run-all` (`Bootstrap -> X-Ray -> Burst -> Harvest -> Recover -> Snowball -> Silver Export`) for end-to-end unattended execution with fault isolation, and prevented HTTP 404 endpoint errors on RapidAPI from falsely deactivating active seeds as `dead_404`.
- **Zero-Overlap Incremental Watermarks & Robust `$0` Snowballing (`storage/state_db.py`, `adapters/serpapi_xray.py`, `adapters/crustdata.py`, `pipelines/burst.py`, `cli.py`):** Added persistent `xray_cursors` (so `discover-seeds` and `run-all` resume from unvisited Google pages), added Crustdata `date_posted >` watermark filtering, upgraded `snowball_seeds_from_posts()` to extract `author_profile_url` and `/posts/<slug>_` author handles (unlocking 1,500+ post-URL candidates), and added `[STAGE 1/7]`..`[STAGE 7/7]` progress banners with elapsed timings to `pulse run-all`.
- **Bright Data Empty-URL 400 Guard & Fresh-Run `run-all` (`adapters/brightdata.py`, `pipelines/bootstrap.py`, `storage/state_db.py`, `cli.py`):** Filtered empty/non-`/in/` URLs out of Bright Data batches before triggering (preventing 1 blank URL from failing a 25-seed batch with HTTP 400), ordered `list_active_seeds()` by `empty_sync_streak ASC` so active posters precede previously-empty seeds, and added `--skip-bootstrap` + clean fresh-run auto-resume logging in `pulse run-all`.
- **Handoff Readiness (`cli.py`, `pipelines/export_silver.py`, `.github/workflows/test.yml`):** Added `pulse doctor` preflight check (API keys, vendor usage, unscraped seed counts), enabled `filter_non_english=True` by default on `export-silver`/`run-all` (toggleable via `--no-filter-non-english`) with explicit logging, added non-destructive `domain_relevant_posts`/`off_domain_posts` telemetry, added `--mode delta` support to `pulse run-all`, and added GitHub Actions CI (`pytest`).
- **Large-Dataset Scalability (`storage/state_db.py`, `core/exporter.py`, `pipelines/export_silver.py`, `cli.py`, `pyproject.toml`):** Added bounded-memory SQLite streaming (`iter_posts_for_silver(chunk_size=10000)`) and optional Polars export engine (`--engine auto|pandas|polars`, `--polars-threshold 100000`, `pip install '.[scale]'`) with automatic Pandas fallback when Polars is absent or below threshold.
- **Executive Presentation (`docs/Social_Pulse_Ingest_Presentation.pptx`):** Added an 8-slide business/engineering PowerPoint deck summarizing verified POC metrics (`11,037` raw / `10,662` clean Silver posts), multi-branch architecture, provider quotas & yields, ICP/engagement tiers, weekly delta vs. blue-green comparison, limitations, and Phase 4 multi-platform roadmap.
- **Short-Text Engagement Rescue (`core/hygiene.py`, `pipelines/export_silver.py`):** Rescued high-engagement short posts (`reactions >= 10`, `comments >= 3`, or `reposts >= 2`) and `repost_with_thoughts` where combined body+thoughts >= `min_chars`, while keeping empty LinkedIn wrapper stubs (`"<Name>'s Post"`) in `junk_posts.csv`.
- **Non-Destructive Silver Merge & Updated Deck (`pipelines/export_silver.py`, `cli.py`, `docs/Social_Pulse_Ingest_Presentation.pptx`):** `export-silver` now merges and deduplicates by `post_id` into existing Silver CSV/Parquet files by default (opt-out via `--overwrite`), preserving historical rows while graduating rescued junk; updated the 9-slide executive deck with `$0` Snowballing details, live `13,502` raw / `12,997` clean Silver metrics, and a client-focused Recommendations & Production Roadmap slide.
- **High-Level Two-Layer Draw.io Diagram (`docs/pipeline_architecture_high_level.drawio`):** Added a simplified 2-layer executive Draw.io architecture diagram (Layer 1: Discovery, Multi-Branch Ingestion & Resilience -> Layer 2: Bronze-to-Silver Storage, Hygiene & Client Handoff) and linked it in `README.md`.
- **Pre-Close-Out Polish (`v0.5.0`):** Recomputed `velocity_score` across preserved historical rows during non-destructive Silver merge, tightened `snowball_seeds_from_posts()` slug guardrails, added verified `9,190` (`70.7%`) B2B/AI domain density & 2026 monthly spread to the presentation deck, and tagged release `v0.5.0`.
- **Deck Executive Refinement (`docs/Social_Pulse_Ingest_Presentation.pptx`):** Restructured into 7 Core Slides + 2 Technical Appendices (Appendix A: `$0` Snowballing & Silver Merge; Appendix B: Production Hardening), reconciled `12,997 + 464 + 41 = 13,502` on Slide 2, removed zero-yield rows/code identifiers from core slides, and promoted `70.7% B2B/AI Relevant`, `1.82% Max Author Share`, and `12/12 Months` into a top proof strip on Slide 5.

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
