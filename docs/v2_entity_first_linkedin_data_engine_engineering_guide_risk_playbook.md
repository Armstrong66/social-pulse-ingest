# V2 Entity-First LinkedIn Data Engine: Engineering Guide & Risk Playbook

**Scope:** Data Ingestion & Hygiene Layer ONLY (Bronze $\rightarrow$ **Silver Handoff**). Produces the frozen **18-column CSV/JSON/Parquet contract** for the downstream BERTopic + LLM Taxonomy team. No GNN or taxonomy changes are required.

**Financial Constraint:** $\$0$ **upfront commitment.** Prove real volume, freshness, and exact unit economics using free-tier credits first, then present hard numbers to the supervisor and client before approving a $\$39\text{--}\$49/\text{mo}$ production API budget.

## 1. Medallion Architecture & Clean Team Boundary (Bronze $\rightarrow$ Silver $\rightarrow$ Gold)

You caught a critical architectural overlap: **heavy semantic/domain filtering belongs to your Taxonomy & Clustering teammate, not the Data Ingestion layer.** Filtering too aggressively upstream risks false negatives (dropping posts that use emerging terminology before BERTopic ever sees them) and duplicates the embedding work your teammate is already running.

> **Cost Reality Check:** Embedding $50,000$ posts ($\sim 200$ tokens each $= 10\text{M}$ tokens) with OpenAI `text-embedding-3-small` costs roughly $\$0.20$ **total**. There is no financial need to run a heavy semantic filter upstream just to save embedding tokens.

Lock this exact **Bronze** $\rightarrow$ **Silver** $\rightarrow$ **Gold** boundary across the team:

| Layer | Owner | Storage / Artifact | What Happens Here | What Does **NOT** Happen Here | 
| ----- | ----- | ----- | ----- | ----- | 
| **Bronze** *(Raw Archive)* | **You** *(Data Eng)* | `outputs/bronze/raw_responses/` + `v2_state.sqlite` (`raw_posts`) | Immutable raw API JSON payloads + 100% of harvested posts stored in SQLite WAL for audit, re-parsing, deduplication, and watermark state. | No dropping rows, no irreversible text edits. | 
| **Silver** *(Clean Handoff)* | **You** *(Data Eng)* | `outputs/silver/stage2_enrich_and_rank.csv` *(+ `.parquet` / `.json`)* | **Strictly structural & hygiene prep:** URN/content deduplication, Snowflake UTC decoding, `NFKC` Unicode normalization, repost classification, hard-junk routing (empty `< 60` chars, explicit job spam, non-English), ICP seniority tagging, and engagement/velocity scoring. | **No heavy semantic/topic filtering, no clustering, no taxonomy assignment.** *(Optional: include a non-destructive `domain_hint` flag in SQLite only, never drop valid executive posts unless `--strict-domain` is explicitly passed).* | 
| **Gold** *(Analytics & Trends)* | **Teammate** *(BERTopic + LLM); trend analysis is handled by third teammate specifically* | `outputs/gold/taxonomy_posts.parquet` (Trend Reports are generated from the parque at the third and final stage) | OpenAI embeddings, UMAP + HDBSCAN clustering, outlier (`-1`) / off-topic filtering, LLM topic naming, sentiment extraction, and monthly trend aggregation. | Does not re-scrape, re-dedupe, or fix broken dates/encodings. | 

**Why this boundary is cleaner:** Your teammate's pipeline receives a spotless, 100% schema-validated **Silver** dataset (`stage2_enrich_and_rank.csv` kept as the filename for zero-friction backward compatibility), and they retain full ownership over semantic filtering, taxonomy, and clustering (**Gold**).

## 2. Reconciling & Debunking the Two Planning Documents

Your two research documents agree on the core breakthrough—**abandoning Keyword-First Search in favor of Entity-First (Author & Company Timeline) Harvesting**—but diverge on *how* to fetch those timelines. Here is the final reconciliation:

| Dimension | Doc 1 (Open Plan) | Doc 2 (Uploaded Plan) | Engineering Verdict & Reconciliation | 
| ----- | ----- | ----- | ----- | 
| **Core Paradigm** | Entity-First Seed Registry | Author-First Graph Snowballing | **100% Aligned.** Only reliable way to break the $1,000$-post search cap and hit $20\text{K}\text{--}50\text{K}+$ high-signal posts. | 
| **Custom `curl_cffi` Scraper + Residential Proxies** | Explicitly rejected for V2 | Proposed as "Path B" ($\$5$ proxy test) | **Debunk / Hold Off.** LinkedIn aggressively serves `/authwall` redirects on signed-out `/in/{slug}/recent-activity/all/` profile feeds (unlike isolated `/posts/` URLs). Violates the $\$0$ **upfront spend** rule. Keep documented strictly as a Phase 3 option if volume exceeds $250\text{K}+$ posts/month. | 
| **Authenticated Voyager API (Burner Accounts)** | Rejected for short turnaround | Proposed as "Path C" (Unipile / LinkupAPI at $\$55/\text{mo}$) | **Hold Off.** Introduces burner-account lifecycle management, checkpoint rotation, and compliance friction unnecessary for $20\text{K}\text{--}50\text{K}$ posts. | 
| **Cookieless Extraction Engine** | Page-billed APIs (RapidAPI `Fresh LinkedIn` / Datamagnet at $\$39\text{--}\$49/\text{mo}$) | Per-profile Apify actors (`automation-lab`, `meka.im`) | **Reconcile via Adapter Pattern.** Abstract the fetcher behind `BaseProfileAdapter` and run a $\$0$ **free-tier shootout** on 20 active profiles (Datamagnet 100 free credits vs. RapidAPI free tier vs. Apify $\$5$ free credit) to measure *actual* posts/credit, freshness, and field completeness. | 

**Key Economic Reality:**

* **Apify per-profile actors** often return only the latest $10\text{--}20$ posts per profile. Good for weekly delta syncs, but hitting $50,000$ historical posts requires $3,300+$ active profiles.

* **Page-billed APIs** (RapidAPI `Fresh LinkedIn Profile Data` / Datamagnet `/person/activity`) paginate deeper ($50\text{--}150+$ posts per active author), meaning **just** $500\text{--}1,000$ **active leaders yield** $25,000\text{--}75,000+$ **posts**.

## 3. Direct Answers to Your Core Architecture Questions

### Q1: Does Entity-First work as a weekly recurring pipeline without overlapping or duplicating?

**Yes—via watermark + consecutive-ID stopping:**

* **Initial Backfill (Run 1):** Paginates backward through each seed's history (e.g., up to 12–18 months or 100 posts/profile) to build your $20\text{K}\text{--}50\text{K}+$ base corpus.

* **Weekly Delta-Sync (Run 2+):** Fetches **only Page 1** of each active profile (1 API call $= 20\text{--}50$ newest posts). Because most LinkedIn executives post $1\text{--}7$ times/week, **1 call covers the entire week**, cutting ongoing API usage by $80\%\text{--}95\%$.

* **Engagement Maturity Bonus:** Re-fetching Page 1 weekly automatically updates `reactions`, `comments`, and `reposts` on last week's posts via SQLite `UPSERT`, solving engagement immaturity bias.

### Q2: How do I bootstrap 500–1,500 profiles for $\$0$ when I only have \~50 posts right now?

**Do NOT spend free SerpAPI credits searching `/posts/` URLs** ($10$ posts/credit). Use 4 zero/low-cost bootstrapping levers instead:

1. **Extract from Existing 50 Posts (0 credits):** Pull every `author_profile_url`, `repost_original_author_url`, and `@mention` URL ($\sim 40\text{--}80$ seeds).

2. **Public Curated Leaderboards & Conference Speaker Rosters (0 credits — Highest Leverage):** Public lists (Favikon B2B/AI rankings, Pavilion, RevGenius, GTM Partners, Marketing AI Institute, SaaStr, INBOUND, AI Engineer Summit) link directly to $300\text{--}500$ pre-vetted Tier-1 LinkedIn profiles.

3. **Profile X-Ray (`site:linkedin.com/in`) (Low credits):** If you have 20–30 free SerpAPI calls left, search **profiles**, not posts:
   `site:linkedin.com/in ("VP Marketing" OR "CMO" OR "Head of GTM" OR "CRO") ("AI" OR "Agentic" OR "B2B SaaS")`
   *Math:* $1\text{ SERP call} = 10\text{ profiles} \times 50\text{ posts} = \mathbf{500\text{ posts/call}}$ ($50\times$ higher yield than searching `/posts/`).

4. **Target Company Pages (0 credits):** Curate $100\text{--}150$ top B2B SaaS & Agentic AI company slugs (`/company/clay-hq`, `/company/gong-io`, `/company/hubspot`, `/company/6sense`, `/company/langchain`, etc.).

### Q3: Should we snowball authors from reposts?

**Yes—extract the *Original Author* of reposts, NOT the reposter.**

* **Anti-Echo-Chamber Gate:** Only promote a snowballed original author into `seed_entities` if:

  1. Their headline matches your ICP Seniority/Domain regex (or they are a target company page), **AND**

  2. They were reposted or mentioned by $\ge 2$ *distinct* Tier-1 seed authors.

### Q4: What about off-topic posts on an executive's timeline?

Under the clean **Bronze** $\rightarrow$ **Silver** $\rightarrow$ **Gold** split:

* **Silver (You)** only removes **objective structural hygiene junk**: empty/short posts (`< 60` chars), explicit job-listing spam (`"we are hiring"`, `"apply now"`), and non-English posts (routing them to `junk_posts.csv` with `junk_reason`).

* **Gold (Your Teammate)** handles **semantic/topical filtering** via BERTopic (`topic == -1` outliers + LLM cluster review).

* *Optional Escape Hatch:* Keep a lightweight, non-destructive regex check (`--filter-domain` flag, **OFF by default**) in your Silver exporter in case your teammate *later* asks you to pre-trim completely off-topic personal posts (e.g., holiday greetings).

## 4. Deep-Dive Failure Modes, Critical Evaluations & Mitigations (18 Production Traps)

Before your coding assistant writes V2, engineer explicitly against these **18 real-world failure modes** grouped by layer:

### A. Vendor & API Economics Traps

1. **Free-Tier "Honeypot" / Stale Cache Confound (Critical Benchmark Risk):**

   * *Failure:* Some cheap RapidAPI/third-party endpoints serve *cached* LinkedIn dumps that are 3–6 months stale on free tiers—making them look fast and cheap during a benchmark while failing completely on weekly trend tracking.

   * *Mitigation:* In `pulse benchmark`, assert **freshness** against 5 known daily-posting executives. Automatically fail any vendor whose `max(published_at)` lags live LinkedIn by $> 7$ days.

2. **Infinite Pagination / Credit Runaway Bug:**

   * *Failure:* Flaky third-party APIs occasionally return the same `next_cursor` or repeat the final page indefinitely, burning $10,000$ credits in 2 minutes.

   * *Mitigation:* Enforce three hard guardrails on every run: (a) `max_pages_per_profile` cap (e.g., `5` for backfill, `1` for delta); (b) **zero-new-IDs break** (if a page returns $0$ unseen `post_id`s, stop immediately); (c) global `--max-credits` circuit breaker per CLI run.

3. **Vendor Rug-Pulls, HTTP 429/502 Storms & JSON Schema Drift:**

   * *Failure:* Unofficial LinkedIn APIs silently rename nested JSON keys or throttle aggressively without warning.

   * *Mitigation:* Persist untouched raw JSON responses to `outputs/bronze/raw_responses/{provider}/{run_id}/` *before* parsing (enables zero-cost local re-parsing if keys change); use `tenacity` exponential backoff with jitter; trip a circuit breaker after $5$ consecutive `429`/`5xx` errors.

4. **Silent Text Truncation & Missing Repost Originals:**

   * *Failure:* Some endpoints truncate posts at $\sim 1,200$ chars (`…see more`) or return blank bodies on pure reposts.

   * *Mitigation:* Track `truncation_rate` (% ending in `...` / `see more`) and `empty_repost_rate` in `pulse benchmark`. Disqualify any vendor exceeding $5\%$.

### B. LinkedIn Data & Pagination Traps

5. **The Pinned-Post Watermark Trap (Classic Delta-Sync Bug):**

   * *Failure:* Profiles pin 1–3 old posts (e.g., from 2024) at the top of their feed. A naive check (`if published_at < watermark: break`) aborts on post #1 and misses all new posts.

   * *Mitigation:* Ignore `is_pinned == True` and the first $3$ items of Page 1 for stop logic. Stop paginating only after $3$ **consecutive already-known `post_id`s** OR a full page where `max(published_at) < watermark - 48h`.

6. **Pagination Cursor Expiration / Mid-Backfill Drift:**

   * *Failure:* Interleaving Page 1 across 500 profiles before requesting Page 2 causes LinkedIn pagination tokens to expire (HTTP 400) or shift when authors publish new posts.

   * *Mitigation:* Finish all backfill pages for a single profile in one tight sequential loop (concurrent *across* profiles, sequential *within* a profile) and rely on SQLite `UPSERT` idempotency.

7. **Relative Date Drift (`"2w"`, `"3mo"`, `"1yr"`):**

   * *Failure:* Fuzzy relative strings corrupt downstream monthly trend aggregation and `velocity_score`.

   * *Mitigation:* **Decode LinkedIn's 64-bit Snowflake ID directly** as primary `published_at`:
     

     $$
     \text{timestamp\_ms} = \lfloor \text{int}(\text{post\_id}) / 2^{22} \rfloor \quad (\text{i.e., } \texttt{int(post\_id) >> 22})
     $$

     
     Fall back to API dates only for non-numeric IDs.

8. **Cross-URN Duplicate Explosion (`activity` vs. `ugcPost` vs. `share`):**

   * *Failure:* The same post appears under different URN prefixes across endpoints/reposts, inflating topic clusters.

   * *Mitigation:* Canonicalize numeric IDs AND enforce a secondary `UNIQUE` fingerprint: `sha256(author_slug + normalized_text[:150])`.

9. **Profile Slug Changes & 404/301 Redirects:**

   * *Failure:* Executives rename their vanity URL (`/in/jane-doe-old` $\rightarrow$ `/in/jane-doe-cmo`) or delete accounts, causing perpetual failing API calls.

   * *Mitigation:* Store LinkedIn's immutable `member_urn` once retrieved; after $2$ consecutive `404` responses, set `seed_entities.status = 'inactive'` and skip automatically.

### C. Text Hygiene & Preprocessing Traps (Silver Layer)

10. **LinkedIn "Fancy Unicode" Fonts Breaking Regex & c-TF-IDF (Huge Real-World Gotcha):**

    * *Failure:* LinkedIn creators frequently use mathematical Unicode bold/italic generators (e.g., `𝗔𝗜 𝗔𝗴𝗲𝗻𝘁𝘀` instead of `AI Agents`). Naive regexes, tokenizers, and BERTopic c-TF-IDF treat `𝗔𝗜` as an unknown symbol instead of `AI`!

    * *Mitigation:* Run `unicodedata.normalize("NFKC", text)` in Silver hygiene so stylized Unicode fonts fold cleanly into standard ASCII letters before hashtag extraction or export.

11. **Multilingual Global B2B Noise:**

    * *Failure:* Global AI/GTM executives often post in French, Spanish, German, or Portuguese, creating fragmented non-English clusters in an English BERTopic pipeline.

    * *Mitigation:* Run fast local language detection (`lingua-py` or `langdetect`) in Silver hygiene on posts $\ge 60$ chars; route non-English posts to `junk_posts.csv` (`junk_reason = "non_english"`).

12. **CSV Corruption from Emojis, Quotes & Multiline Formatting:**

    * *Failure:* `\r\n` line breaks, unescaped quotes, and emojis break naive CSV readers.

    * *Mitigation:* Normalize `\r\n` $\rightarrow$ `\n`, export with `csv.QUOTE_ALL` (UTF-8), also emit `.parquet` (preferred for Python/BERTopic), and run a post-export round-trip assertion (`assert len(pd.read_csv(out)) == expected_rows`).

### D. Statistical, Sampling & Bias Confounds

13. **Engagement Immaturity Bias:**

    * *Failure:* A post scraped 2 hours after publishing has $3$ likes and gets labeled `Low`, even if it goes viral the next day.

    * *Mitigation:* Compute `engagement_tier` percentiles strictly over posts $\ge 48\text{ hours}$ old; label newer posts `Pending_Maturity` (automatically resolved on the next weekly Page-1 refresh).

14. **Mixed-Age Percentile Skew:**

    * *Failure:* Pooling 2-year-old posts with 3-day-old posts skews `engagement_tier` toward older posts and makes `velocity_score` decay unfairly for older evergreens.

    * *Mitigation:* Document age-bucket behavior clearly and keep `published_at` exact (Snowflake UTC) so downstream trend analysis can slice cleanly by month/quarter.

15. **Ghost / Inactive Seed Decay:**

    * *Failure:* $\sim 30\%$ of scraped executives rarely post; polling them weekly wastes $30\%$ of API budget.

    * *Mitigation:* Track `empty_sync_streak` in `seed_entities`. Auto-demote profiles with `last_post_at > 90 days ago` from `weekly` to `quarterly` cadence.

16. **Mega-Influencer & Company-Page Dominance:**

    * *Failure:* A few 500K-follower accounts monopolize `Top_10_Pct` engagement, drowning out niche B2B VPs.

    * *Mitigation:* Balance the seed registry across 4 quotas (`C-Suite/Founders`, `VP/Director GTM & Marketing`, `AI Builders`, `Target Companies`) and retain `author_icp_tier` + `author_seniority` in Silver so downstream analysts can stratify by tier.

17. **Repost Chain Amplification Bias:**

    * *Failure:* 15 seed leaders resharing the exact same viral post causes that text to appear $15\times$ in BERTopic, distorting cluster sizes.

    * *Mitigation:* Store `original_post_id` in SQLite. Provide a CLI flag (`--dedupe-pure-reposts`, default `True` for Silver CSV) that collapses identical `pure_repost` bodies while preserving all `repost_with_thoughts` rows.

### E. System & Operational Traps

18. **Mid-Run Crashes & Windows/Excel File Locks:**

    * *Failure:* Buffering 50,000 rows in RAM loses progress on a crash; overwriting a CSV open in Excel throws `PermissionError`.

    * *Mitigation:* Commit every fetched page immediately to **SQLite in WAL mode** (`PRAGMA journal_mode=WAL;`). Write Silver exports atomically via temp file + `os.replace()` with your `.pending.csv` fallback. Use efficient chunked, memory/data-loading to feed/store data safely to avoid hardware spikes.

## 5. Git Repository, Package & CLI Architecture (`social-pulse-ingest`)

Design the codebase as an installable Python package (`pyproject.toml` + `typer` CLI) so you can develop rapidly via `pip install -e .` today **and** hand the client a clean, self-documented CLI app later.

* **Suggested Git Repo Name:** `social-pulse-ingest` *(clean, short, platform-agnostic if X/Reddit/Substack are added later; alternatives: `gtm-pulse-ingest`, `signal-harvest`)*

* **Python Package Name:** `pulse_ingest`

* **Short CLI Command:** `pulse`

### Repository Layout

```
social-pulse-ingest/
├── pyproject.toml                       # Declares package `pulse_ingest` & console_script `pulse`
├── .env.example                         # DATAMAGNET_API_KEY, RAPIDAPI_KEY, APIFY_TOKEN, SERPAPI_KEY
├── v1_archive/                          # LOCKED: V1 SerpAPI + apimaestro scripts & 27 unit tests
├── configs/
│   ├── hygiene_rules.yaml               # Job-spam regexes, ICP seniority/domain regexes, min_chars
│   └── seed_sources.yaml                # Curated leader lists & target company slugs
├── src/
│   └── pulse_ingest/
│       ├── __init__.py
│       ├── cli.py                       # Typer CLI entrypoint (`pulse ...`)
│       ├── adapters/
│       │   ├── base.py                  # BaseProfileAdapter protocol + normalized raw DTO
│       │   ├── datamagnet.py            # Free 100 credits test adapter
│       │   ├── rapidapi_fresh.py        # Page-billed RapidAPI adapter
│       │   └── apify_profile.py         # Free $5 credit fallback adapter
│       ├── storage/
│       │   └── state_db.py              # SQLite WAL manager (seed_entities, raw_posts, fetch_runs)
│       ├── core/
│       │   ├── snowflake.py             # Exact UTC timestamp decoder (int(post_id) >> 22)
│       │   ├── hygiene.py               # NFKC normalization, repost split, langdetect, spam router
│       │   ├── icp_scorer.py            # V1 seniority/ICP regex + engagement/velocity/maturity math
│       │   └── exporter.py              # Atomic 18-col Silver exporter (CSV/JSON/Parquet) + checks
│       └── pipelines/
│           ├── bootstrap.py             # Stage 0: Build seed registry
│           ├── benchmark.py             # Stage 1: $0 vendor shootout + freshness/truncation audit
│           ├── harvest.py               # Stage 2: Async backfill & weekly delta-sync worker
│           └── export_silver.py         # Stage 3: Bronze -> Silver 18-column handoff
├── tests/                               # Pytest suite (Snowflake, NFKC, pinned-post stop, schema)
└── outputs/
    ├── bronze/
    │   ├── raw_responses/               # Untouched JSON payloads by provider/run_id
    │   └── v2_state.sqlite              # Bronze archive + watermarks + run ledger
    └── silver/
        ├── stage2_enrich_and_rank.csv   # Exact 18-column drop-in for BERTopic + LLM team
        ├── stage2_enrich_and_rank.parquet
        ├── stage2_enrich_and_rank.json
        └── junk_posts.csv

```

### Standard CLI Commands (Dev Mode & Client-Ready)

Install locally in editable mode once:

```
pip install -e ".[dev]"

```

Run either via the short **`pulse`** CLI (client-friendly) or via `python -m pulse_ingest.cli` (engineer dev mode):

| Stage | Command | What It Does | 
| ----- | ----- | ----- | 
| **1. Bootstrap Seeds** | `pulse bootstrap --from-v1 outputs/v1.csv --lists configs/seed_sources.yaml` | Populates `seed_entities` in SQLite from V1 authors, curated lists, and target companies ($\$0$). | 
| **2.** $\$0$ **Shootout** | `pulse benchmark --sample 20 --providers datamagnet,rapidapi,apify` | Runs 20 active profiles across free tiers; prints posts/credit, freshness lag, truncation %, and projected cost for $20\text{K}/50\text{K}$ posts. | 
| **3. Harvest (Backfill)** | `pulse harvest --provider rapidapi --mode backfill --max-pages 5 --max-credits 1000` | Async resumable historical pull with per-page SQLite WAL commits and credit circuit breaker. | 
| **4. Harvest (Weekly)** | `pulse harvest --provider rapidapi --mode delta --cadence weekly` | Pulls Page 1 only for active seeds, updates recent engagement counts, and snowballs verified repost authors. | 
| **5. Export Silver** | `pulse export-silver --out outputs/silver/ --dedupe-pure-reposts` | Applies Silver hygiene (`NFKC`, job-spam/non-English routing, maturity-safe percentiles) and exports the exact 18-column contract. | 
| **6. Health / Audit** | `pulse status` | Prints DB totals (Bronze vs. Silver vs. Junk), active vs. quarterly seeds, and cumulative API credits spent. | 

### Minimal `pyproject.toml` Snippet for Your Coding Assistant

```
[build-system]
requires = ["setuptools>=68.0"]
build-backend = "setuptools.build_meta"

[project]
name = "social-pulse-ingest"
version = "0.2.0"
requires-python = ">=3.11"
dependencies = [
    "typer>=0.12.0",
    "httpx>=0.27.0",
    "tenacity>=8.3.0",
    "pandas>=2.2.0",
    "pyarrow>=16.0.0",
    "pyyaml>=6.0.0",
    "langdetect>=1.0.9",
    "python-dotenv>=1.0.1",
]

[project.scripts]
pulse = "pulse_ingest.cli:app"

[tool.setuptools.packages.find]
where = ["src"]
```

## 6. SQLite Bronze State Schema & Frozen 18-Column Silver Contract

### Bronze Tables (`v2_state.sqlite`)

1. **`seed_entities`**: `entity_id` (PK slug), `member_urn` (immutable ID), `entity_type` (`person` | `company`), `profile_url`, `display_name`, `headline`, `icp_tier`, `source`, `status` (`active` | `inactive`), `sync_cadence` (`weekly` | `quarterly`), `empty_sync_streak`, `last_scraped_at`, `newest_post_at`, `oldest_post_at`.

2. **`raw_posts`**: `post_id` (PK), `content_hash` (UNIQUE), `entity_id` (FK), `post_url`, `published_at` (Snowflake UTC), `scraped_at`, `post_type`, `original_post_id`, `original_author_url`, `full_text`, `repost_thoughts`, `hashtags`, `reactions`, `comments`, `reposts` (updated on conflict), `lang`, `junk_reason`.

3. **`fetch_runs`**: `run_id`, `provider`, `mode`, `started_at`, `credits_used`, `profiles_fetched`, `new_posts`, `updated_posts`, `errors_count`.

### Silver Handoff Contract (`outputs/silver/stage2_enrich_and_rank.csv`)

Unchanged 18 columns so the BERTopic + LLM team requires **zero code edits**:

1. `post_id`, `post_url`, `published_at`, `post_type`, `full_text`, `repost_thoughts`, `hashtags`

2. `author_name`, `author_profile_url`, `author_headline`, `author_seniority`, `author_icp_tier`

3. `reactions`, `comments`, `reposts`, `engagement_score`, `velocity_score`, `engagement_tier`

## 7. Execution Sequence to Win Supervisor & Client Sign-Off ($\$0$ Upfront)

1. **Phase 0 — Freeze V1 & Bootstrap Seeds (Day 1,** $\$0$**):** Move V1 into `v1_archive/`, initialize `pulse-ingest`, and run `pulse bootstrap` to assemble $300\text{--}500$ verified Tier-1/2 seeds + top B2B/AI companies.

2. **Phase 1 — The** $\$0$ **Free-Tier Shootout (Day 2,** $\$0$**):** Run `pulse benchmark --sample 20` across free tiers. Verify freshness ($<7\text{d}$ lag), truncation ($<5\%$), and actual posts/credit.

3. **Phase 2 — Supervisor & Client Gate (Day 3):** Present the $500\text{--}1,500+$ real Silver posts already harvested at $\$0$ cost alongside the benchmark table showing exact projected cost to unlock $20,000\text{--}50,000+$ posts for $\$39\text{--}\$49$.

4. **Phase 3 — Production Backfill & Silver Handoff (Day 4–5):** Run `pulse harvest --mode backfill` and `pulse export-silver` to deliver $20,000\text{--}50,000+$ clean, hygiene-validated rows straight into your teammates' Gold BERTopic + LLM pipeline.