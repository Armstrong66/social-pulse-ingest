# LinkedIn post discovery and ranking

The pipeline searches Google through SerpAPI for public LinkedIn posts about AI
in marketing and go-to-market work, enriches a bounded set with the Apify
LinkedIn post scraper, and exports ranked CSV and JSON files.

## Setup (Windows PowerShell)

From this folder, run:

```powershell
.\setup.ps1
```

This creates `.venv` and installs the pinned dependencies. The virtual
environment can reuse already-installed packages from the selected local
Python installation; missing dependencies are installed into `.venv`. Copy
your SerpAPI key and Apify token into `.env`:

```dotenv
SERPAPI_KEY=your_serpapi_key
APIFY_TOKEN=your_apify_token
```

The setup script creates `.env` from `.env.example` only when `.env` is absent;
it never overwrites existing credentials.

## Run both stages

```powershell
.\run_pipeline.ps1
```

Defaults search five targeted query variations, up to two result pages per
query, and the previous year. Stage 2 sends at most 25 candidates to Apify.
Candidates are enriched one at a time to reduce synchronous actor timeout risk
and preserve an unambiguous link for every result.

Discovery accumulates into `stage1_candidates.json`; repeated URLs are
normalized and deduplicated while search queries and date windows are retained
as provenance. Each run reports duplicate URLs found within that search and
URLs already stored.

Enrichment appends new posts to the existing ranked JSON and CSV, deduplicates
by normalized LinkedIn URL, reports duplicates, and skips posts already
enriched. Results are saved after each successful request. If a run stops, run
it again: completed URLs are skipped and processing continues with new ones.
To intentionally refresh existing posts, pass `--refresh-existing` to stage 2:

```powershell
.\.venv\Scripts\python.exe .\stage2_enrich_and_rank.py --limit 25 --refresh-existing
```

Adjust the date window and volume when needed:

```powershell
.\run_pipeline.ps1 -Pages 3 -TimeWindow qdr:y -Limit 40
```

Use `-Limit 0` to enrich all discovered candidates. Apify's actor is listed at
$4 per 1,000 successful results, plus Apify platform usage. The default limit
of 25 is about $0.10 in per-result charges if all 25 succeed.

## Outputs

- `stage1_candidates.json`: deduplicated URLs, search query, and date window.
- `top_linkedin_posts.csv` and `top_linkedin_posts.json`: posts passing the
  120-character quality filter, sorted by weighted engagement.

Run the stages individually with `.venv\Scripts\python.exe` if you want to
inspect or reuse candidates between stages. Set `--limit 0` to stage 2 to
process all candidates. Generated files and credentials remain local and are
excluded from version control.
