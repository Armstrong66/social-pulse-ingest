# LinkedIn Post Discovery & Ranking Pipeline

A two-stage data pipeline that discovers public LinkedIn posts about AI in marketing and go-to-market (GTM) via SerpAPI, enriches and classifies them via Apify into an 18-column lean schema, and exports ranked CSV and JSON datasets for downstream taxonomy classification and trend analysis.

---

## Architecture

1. **Stage 1 — Discovery (`stage1_discover.py`)**
   - Queries Google Search via SerpAPI across five targeted, parenthesized boolean queries.
   - Canonicalizes LinkedIn URLs (stripping tracking query parameters, trailing slashes, and localized subdomains) and extracts numeric post IDs (`activity-`, `ugcPost-`, `share-`).
   - Accumulates results into `outputs/stage1_candidates.json`, deduplicating URLs while preserving `search_queries` and `search_windows` provenance.

2. **Stage 2 — Enrichment, Hygiene & Ranking (`stage2_enrich_and_rank.py`)**
   - Selects unenriched candidates and sends them to Apify (default actor: `apimaestro~linkedin-post-detail`, configurable via `--actor-id` / `APIFY_ACTOR_ID`, with optional `--fallback-actor-id` / `APIFY_FALLBACK_ACTOR_ID` auto-switching).
   - Normalizes text, classifies reposts (`original`, `repost_with_thoughts`, `pure_repost`), extracts hashtags, and tags `author_seniority` and `author_icp_tier`.
   - Routes empty/short posts and job spam to `outputs/junk_posts.csv` while skipping actor-level scrape errors so failed URLs remain retryable.
   - Computes weighted `engagement_score` (`reactions + 3*comments + 5*reposts`), age-normalized `velocity_score`, and `engagement_tier` percentiles, then atomically writes `outputs/stage2_enrich_and_rank.csv` and `outputs/stage2_enrich_and_rank.json`.

---

## Setup (Windows PowerShell)

1. Create the virtual environment and install dependencies:

```powershell
.\setup.ps1
```

2. Add your API credentials to `.env` (created automatically from `.env.example` on first setup):

```dotenv
SERPAPI_KEY=your_serpapi_key
APIFY_TOKEN=your_apify_token
# Optional: override the default Apify actor or set a fallback actor
# APIFY_ACTOR_ID=apimaestro~linkedin-post-detail
# APIFY_FALLBACK_ACTOR_ID=practicaltools~apify-linkedin-post-scraper
```

---

## Usage & Commands

### Run the Full Pipeline

```powershell
.\run_pipeline.ps1
```

Default parameters: `-Pages 2 -TimeWindow qdr:y -Limit 25 -BatchSize 1 -MinChars 60`.

Customize window, volume, or behavior:

```powershell
# 1-month discovery + enrich all discovered candidates
.\run_pipeline.ps1 -Pages 2 -TimeWindow qdr:m -Limit 0

# 1-year discovery + enrich up to 40 candidates
.\run_pipeline.ps1 -Pages 3 -TimeWindow qdr:y -Limit 40

# Re-scrape already stored posts (incurs Apify usage)
.\run_pipeline.ps1 -RefreshExisting

# Force environment/dependency check before running
.\run_pipeline.ps1 -Setup
```

### Run Stages Individually

**Stage 1 (Discovery):**

```powershell
# Past month, 2 pages per query
.\.venv\Scripts\python.exe .\stage1_discover.py --pages 2 --time-window qdr:m

# Past year, 2 pages per query (appends and merges with existing candidates)
.\.venv\Scripts\python.exe .\stage1_discover.py --pages 2 --time-window qdr:y

# Omit date filter
.\.venv\Scripts\python.exe .\stage1_discover.py --pages 2 --time-window ""
```

**Stage 2 (Enrichment & Ranking):**

```powershell
# Test a single candidate with full Apify run-status and log output
.\.venv\Scripts\python.exe .\stage2_enrich_and_rank.py --limit 1 --verbose

# Enrich all pending candidates
.\.venv\Scripts\python.exe .\stage2_enrich_and_rank.py --limit 0

# Paginate through candidates or override the Apify actor / fallback actor
.\.venv\Scripts\python.exe .\stage2_enrich_and_rank.py --offset 25 --limit 25 --actor-id apimaestro~linkedin-post-detail --fallback-actor-id practicaltools~apify-linkedin-post-scraper

# Refresh existing stored posts
.\.venv\Scripts\python.exe .\stage2_enrich_and_rank.py --limit 25 --refresh-existing
```

### Run Unit Tests

```powershell
.\.venv\Scripts\python.exe -m unittest test_record_utils.py -v
```

---

## Outputs

All pipeline artifacts are written atomically to `outputs/`:

| File | Description |
| :--- | :--- |
| `outputs/stage1_candidates.json` | Deduplicated candidate URLs, snippets, SERP dates, and query/window provenance. |
| `outputs/stage2_enrich_and_rank.csv` | 18-column lean dataset sorted by `engagement_score` and `velocity_score`. |
| `outputs/stage2_enrich_and_rank.json` | Identical 18-column dataset in JSON format for downstream agent/ML ingestion. |
| `outputs/junk_posts.csv` | Posts filtered out for `empty_text`, `short_text`, or `job_spam`. |

### Notes on Dates, Velocity & API Limits

- **`published_at`:** Uses the Apify post timestamp first, falling back to `serp_date` when available. Relative ages (e.g. `2d`, `7 months ago`) are normalized to UTC ISO-8601. Unavailable dates remain empty (`""`) and use a 2-day age fallback for `velocity_score` (reported in the run summary).
- **Apify Actor Errors:** If LinkedIn blocks a cookieless actor run (e.g., `TimeoutError` waiting for `main`), Stage 2 logs the actor error + run log tail and skips writing the URL to `junk_posts.csv` so it can be retried later.
- **CSV Lock Fallback:** If a CSV file is open in Excel or another viewer during export, Stage 2 writes a `.pending.csv` fallback (while saving JSON normally) and auto-syncs/cleans it on the next unlocked run.
