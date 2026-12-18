# Social Pulse Ingest (`pulse`) & V1 LinkedIn Pipeline

A two-track LinkedIn data ingestion and hygiene pipeline for B2B/GTM and AI-marketing intelligence:

- **V2 Entity-First Bronze Engine (`src/pulse_ingest/`, CLI: `pulse`)** — Bootstraps verified leader & company seeds into SQLite WAL (`outputs/bronze/v2_state.sqlite`), benchmarks cookieless profile/company feed providers (`datamagnet`, `apify`, `rapidapi`) with full per-seed and per-provider contribution logging, and archives raw JSON payloads.
- **V1 Keyword Discovery & Enrichment (`stage1_discover.py`, `stage2_enrich_and_rank.py`, `run_pipeline.ps1`)** — Uses SerpAPI across multiple time windows to discover public LinkedIn post URLs (and feed new author/company seeds into V2), enriches via Apify (`apimaestro~linkedin-post-detail` with fallback actor support), and exports the 18-column lean Silver schema (`outputs/stage2_enrich_and_rank.csv` and `.json`).

> **Architecture Diagrams:** View the full visual pipeline in [docs/pipeline_architecture_mermaid.md](docs/pipeline_architecture_mermaid.md) (Mermaid), open [docs/pipeline_architecture_high_level.drawio](docs/pipeline_architecture_high_level.drawio) (high-level 2-layer overview), or [docs/pipeline_architecture.drawio](docs/pipeline_architecture.drawio) (detailed) in Draw.io.

---

## Setup (Windows PowerShell)

**Option A — Conda (recommended so `pulse` runs directly without `.venv\Scripts\pulse.exe`):**

```powershell
.\setup.ps1 -Conda
conda activate pulse
pulse --help
```

*(Or manually: `conda env create -f environment.yml`, then `conda activate pulse`.)*

**Option B — Local `.venv`:**

```powershell
.\setup.ps1
```

2. Configure `.env` (created from `.env.example` on first setup):

```dotenv
SERPAPI_KEY=your_serpapi_key
APIFY_TOKEN=your_apify_token
DATAMAGNET_API_KEY=your_datamagnet_key
RAPIDAPI_KEY=your_rapidapi_key
# Optional RapidAPI host overrides (defaults to real-time-linkedin-scraper.p.rapidapi.com)
# RAPIDAPI_HOST=real-time-linkedin-scraper.p.rapidapi.com
# RAPIDAPI_PROFILE_ENDPOINT=/profile-posts
# RAPIDAPI_COMPANY_ENDPOINT=/company-posts
# RAPIDAPI_PARAM_MODE=username
```

---

## V2 Entity-First Commands (`pulse`)

*(With `conda activate pulse`, run `pulse ...` directly; if using `.venv`, replace `pulse` with `.\.venv\Scripts\pulse.exe`.)*

```powershell
# 0. (Recommended) Single unattended end-to-end run across all branches & stages:
pulse run-all --include-burst --verbose
# Or sustainable recurring providers only (Bright Data + Apify + SerpAPI):
# pulse run-all --sustainable-only --verbose

# 1. Bootstrap seeds from V1 outputs + configs/seed_sources.yaml into SQLite WAL
pulse bootstrap --verbose

# 2. Expand seeds via SerpAPI X-Ray (`site:linkedin.com/in` & `/company`, 10x yield/call)
pulse discover-seeds --pages 2 --verbose

# 3. Promote reposted/mentioned authors into seed_entities at $0 API cost
pulse snowball --min-refs 2 --verbose

# 4. High-volume harvest (`auto` routes /in/ -> Bright Data -> Apify; /company/ -> Datamagnet -> Apify)
pulse harvest --provider auto --branch sustainable --mode backfill --max-pages 10 --max-posts 100 --max-credits 4900 --batch-size 25 --verbose

# 4b. Recover any timed-out Bright Data snapshots without re-triggering or re-paying
pulse recover-snapshots --verbose

# 5. Export 18-column Silver handoff + provider_attribution_report.json
pulse export-silver --out outputs/silver --dedupe-pure-reposts --verbose

# 6. Check Bronze SQLite totals (seeds, raw posts, fetch runs, credits)
pulse status
```

**Verified Provider Behavior:**
- **`apify` (`harvestapi~linkedin-profile-posts`):** Supports both person and company seeds (`100` posts across `5` seeds, `0.15d` freshness lag, `0%` truncation).
- **`datamagnet` (`/api/v1/company/posts`):** High-yield for company seeds (`20` posts per `1` credit, `0.2d` freshness lag); `/api/v1/person` returns profile metadata only.
- **`rapidapi`:** Host-configurable via `RAPIDAPI_HOST` (defaults to `real-time-linkedin-scraper.p.rapidapi.com`, with `fresh-linkedin-profile-data.p.rapidapi.com` preset).

---

## V1 SerpAPI Seed-Discovery & Enrichment Commands

```powershell
# Full V1 pipeline (defaults: -Pages 2 -TimeWindow qdr:y -Limit 25)
.\run_pipeline.ps1

# Discover more URLs/seeds across different windows (appends & deduplicates)
.\.venv\Scripts\python.exe .\stage1_discover.py --pages 2 --time-window qdr:m
.\.venv\Scripts\python.exe .\stage1_discover.py --pages 2 --time-window qdr:y

# Enrich pending V1 candidates (use --limit 1 --verbose to test, --limit 0 for all)
.\.venv\Scripts\python.exe .\stage2_enrich_and_rank.py --limit 25 --verbose
```

---

## Running Tests

```powershell
.\.venv\Scripts\python.exe -m pytest test_record_utils.py tests/test_phase1_foundation.py -v
```

---

## Outputs Layout

- `outputs/bronze/v2_state.sqlite` — SQLite WAL Bronze archive (`seed_entities`, `raw_posts` with `platform` & `author_headline` snapshots, `fetch_runs`).
- `outputs/bronze/raw_responses/` — Untouched API JSON payloads by provider and run ID.
- `outputs/bronze/run_audits/` — Per-run JSON audit reports (`fetched`, `inserted`, `updated`, `dropped`, `anomalies`, `per_seed`).
- `outputs/stage1_candidates.json` — V1 SerpAPI deduplicated URLs and query/window provenance.
- `outputs/stage2_enrich_and_rank.csv` & `.json` — 18-column lean Silver handoff for Taxonomy & Trend Analysis.
- `outputs/junk_posts.csv` — Filtered empty/short posts and job spam (with `.pending.csv` Excel lock fallback).
