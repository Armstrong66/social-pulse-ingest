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
The wrapper accepts `-BatchSize`, `-MinChars`, and `-RefreshExisting`; use
`-RefreshExisting` only when intentionally paying to rescrape stored posts.

Discovery accumulates into `outputs/stage1_candidates.json`; repeated URLs are
normalized and deduplicated while search queries and date windows are retained
as provenance. Each run reports duplicate URLs found within that search and
URLs already stored.

Enrichment appends new posts to `outputs/stage2_enrich_and_rank.json` and
`outputs/stage2_enrich_and_rank.csv`, deduplicates by LinkedIn activity ID, reports
duplicates, and skips posts already enriched. Filtered short/job-spam posts are
retained in `outputs/junk_posts.csv`. Results are saved atomically after each
successful batch.
If a run stops, run it again: completed URLs are skipped and processing
continues with new ones. To intentionally refresh existing posts, pass
`--refresh-existing` to stage 2:

```powershell
.\.venv\Scripts\python.exe .\stage2_enrich_and_rank.py --limit 25 --refresh-existing
```

On the first Stage 2 run after upgrading, the previous `top_linkedin_posts.json`
is read and migrated into the new schema without rescraping those records.

Adjust the date window and volume when needed:

```powershell
.\run_pipeline.ps1 -Pages 3 -TimeWindow qdr:y -Limit 40
```

For example, `-BatchSize 1 -MinChars 60 -RefreshExisting` controls the
single-URL Apify batches, minimum text length, and explicit refresh behavior.

Use `-Limit 0` to enrich all discovered candidates. Apify's actor is listed at
$4 per 1,000 successful results, plus Apify platform usage. The default limit
of 25 is about $0.10 in per-result charges if all 25 succeed.

## Outputs

All generated artifacts are written to `outputs/`:

- `outputs/stage1_candidates.json`: deduplicated URLs, search query, and date window.
- `outputs/stage2_enrich_and_rank.csv` and `.json`: 18-column lean schema sorted by
  weighted engagement, with repost classification, author seniority/ICP tags,
  hashtags, and engagement tiers.
- `outputs/junk_posts.csv`: posts filtered for empty/short text or obvious job spam.

`published_at` uses the Apify post date first, then SerpAPI's date when
available. Apify may return relative dates such as `2d`; these are normalized
to UTC ISO-8601. Google does not expose a date for every result; unavailable
dates remain empty and are counted in the run summary rather than fabricated.
Velocity retains the prior two-day age assumption only when no date is
available; the summary reports how many rows use that fallback.

Run the stages individually with `.venv\Scripts\python.exe` if you want to
inspect or reuse candidates between stages. Set `--limit 0` to stage 2 to
process all candidates. Generated files and credentials remain local and are
excluded from version control.
