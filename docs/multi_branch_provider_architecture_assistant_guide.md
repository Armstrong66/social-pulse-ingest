# Multi-Branch Provider Architecture & Assistant Implementation Guide

**Audience:** Coding Assistant / Data Engineering Implementation

**Goal:** Deliver $2,000+$ **real, clean LinkedIn posts at** $\$0$ **upfront cost** (and a clear path to $50,000+$ **posts**) using a **Multi-Branch Data Sourcing Architecture** that separates sustainable recurring APIs from one-time burst trials—while maintaining strict backward compatibility with the frozen **18-column Silver handoff contract**.

## 0. Mandatory Audit-First Protocol (Read Before Editing Code)

Parts of the V2 architecture (`pulse-ingest`, SQLite WAL state, adapters, hygiene, and unit tests) may already be implemented in the repository. **Do NOT blindly overwrite existing working code.**

Before writing or refactoring any file, run this verification checklist:

1. **Inspect Existing Modules:** Check `src/pulse_ingest/` (or equivalent package root), `configs/`, `tests/`, and `outputs/bronze/v2_state.sqlite` to see which adapters, schemas, and CLI commands already exist.

2. **Verify Existing Tests:** Run `pytest` and record the baseline pass/fail count. Every change introduced by this spec must keep all existing tests green.

3. **Diff Before Refactor:** If `BaseProfileAdapter`, `state_db.py`, or `exporter.py` already exist, **extend them backward-compatibly** (additive columns via `ALTER TABLE` migrations, optional config keys with safe defaults) rather than breaking existing method signatures or CLI flags.

## 1. Confirmed Verification: Why Bright Data SERP Is Excluded on the Free Tier

**Web-Verified Finding (Dec 2026):**

* **Pooled Free Credits:** Bright Data grants **5,000 free credits per month** (renews on the 1st of each month, no credit card required), **pooled across its Web Scraper API, SERP API, and Web Unlocker API**. Every Bright Data SERP call directly subtracts from your 5,000 monthly LinkedIn post-harvesting credits.

* **Architecture Decision — 100% Dedicated to LinkedIn Posts:** Do **NOT** build or enable a `brightdata_serp` adapter in V2.

  * In our V2 Entity-First pipeline, **live incoming data does not depend on SERP**—it flows through weekly profile/company delta-syncs (Bright Data Web Scraper API + Apify) and zero-cost repost/mention snowballing.

  * **SerpAPI (250 free searches/mo)** running `site:linkedin.com/in` profile X-rays yields up to $2,500$ profile URLs/month—more than enough for ongoing seed discovery alongside **Crustdata (**$\$20$ **free)** for initial bootstrapping.

  * Allocating **100% of Bright Data's 5,000 monthly credits** exclusively to `brightdata_posts` maximizes post volume and eliminates unnecessary adapter and shared-pool code complexity.

  * *(Phase 2 Note: Bright Data SERP may be reconsidered only if the client later approves paid multi-platform keyword discovery across X, Reddit, or Substack and prefers consolidating onto a single paid Bright Data invoice.)*

## 2. Strategic Architecture: Multi-Branch Data Sourcing

To hit $2,000+$ **posts immediately for** $\$0$ without building a fragile pipeline that dies when free trials expire, separate all providers into **two strictly isolated branches**:

* **Branch A — Sustainable / Recurring Default (`branch: sustainable`):** Renewing monthly free tiers that also scale predictably on pay-as-you-go for $50,000+$ posts. **This is the permanent production default.**

* **Branch B — Burst / One-Time Bootstrap (`branch: burst`):** Non-renewable trials used strictly for one-time seed list creation, initial volume boosts, or optional client-side cross-platform experiments. Once exhausted, flip `enabled: false` in YAML—zero code changes required.

### Complete Provider Registry (Active vs. Documented Optional)

| Provider | Branch | Free Allowance | Role in Pipeline | Status for Current Build |
| :--- | :--- | :--- | :--- | :--- |
| **Bright Data LinkedIn Scraper API** | `sustainable` | **5,000 free records/mo** (renews 1st, no card) | **Primary Post Harvester** (`Discover posts by Profile/Company URL` + date-range delta) — 100% dedicated to posts | **ACTIVE (Primary)** |
| **Apify** *(Free Plan)* | `sustainable` | $\$5/\text{mo}$ **recurring credit** (no card) | **Secondary / Overflow Post Harvester** (cookieless per-profile actors) | **ACTIVE (Secondary)** |
| **SerpAPI** | `sustainable` | **250 searches/mo** (renews monthly) | **Primary Ongoing Seed Discovery** (`site:linkedin.com/in` profile X-ray) | **ACTIVE (Discovery)** |
| **Crustdata** | `burst` | $\$20$ **one-time credits** (no card) | **Primary Bootstrap Seed Discovery** (replaces Datamagnet for volume; `People Search` $= 0.03$ credits/result) | **ACTIVE (Burst Seed — Recommended Next Best)** |
| **Datamagnet** | `burst` | **10 free credits** (one-time) | **Lightweight Verification / Optional Adapter** (too small for bulk; keep adapter wired for paid fallback if client prefers) | **ACTIVE (Test/Wired Only)** |
| **Bright Data SERP API** | `sustainable` | *Shares Bright Data's 5,000-credit pool* | *Deferred to Phase 2 paid multi-platform expansion to avoid cannibalizing LinkedIn post credits* | *Deferred / Do Not Build in V2* |
| **Serper.dev** | `burst` | 2,500 one-time queries (no card) | Optional high-volume Google X-ray discovery | *Documented / Client Optional* |
| **Coresignal** | `burst` | 2,000 credits (**7-day expiry**) | Optional bulk company/executive seed pull (10 credits/record $\approx 200$ profiles) | *Documented / Client Optional* |
| **linkedinscraperapi.com** | `burst` | 1,000 one-time requests (no card) | Optional single `/posts/` URL enricher | *Documented / Client Optional* |
| **Captain Data / Scrapingdog** | `burst` | 100 / 200 credits ($\sim 2\text{--}4$ profiles on Scrapingdog) | Too small for engineering effort; client may test ad-hoc | *Documented / Skip in Core* |

### How This Hits $2,000+$ Clean Posts at $\$0$ (and $50,000+$ Later)

1. **Bootstrap Seeds (Branch B + SerpAPI):** Pull $500\text{--}1,000$ verified B2B/GTM/Agentic AI leader & company URLs using **Crustdata (**$\$20$ **free)** + **SerpAPI (`site:linkedin.com/in`)** + your existing V1 authors.

2. **Harvest Posts (Branch A):** Run **Bright Data Web Scraper API** (full $5,000$ free posts/mo, capped safely at $4,900$) + **Apify** ($\sim 1,000\text{--}2,500$ free posts/mo) across those seeds $\rightarrow$ $5,900\text{--}7,400$ **raw posts/month at** $\$0$, yielding well over $2,000\text{--}5,000+$ **clean Silver posts** immediately.

3. **Scale to** $50,000+$ **& Default Back to Branch A:** Once the supervisor/client approves paid scaling, Bright Data Web Scraper API runs at $\sim \$0.75\text{--}\$1.00$ per $1,000$ records ($\approx \$38\text{--}\$50$ for $50,000$ posts). Disable all `burst` providers in config so weekly delta-syncs run exclusively on **Branch A**.

## 3. Intuitive Config-Driven Switching & Backward Compatibility

To prevent rewriting downstream code whenever a provider fails, changes pricing, or runs out of free credits, implement a **Config-Driven Adapter + Router Pattern**.

### A. Central Provider Config (`configs/providers.yaml`)

```yaml
# configs/providers.yaml
default_mode: "sustainable_only"   # Options: "sustainable_only" | "all_enabled" | "burst_only"

routing:
  post_harvest_order:
    - brightdata_posts
    - apify_profile
    - datamagnet_activity
  seed_discovery_order:
    - crustdata_seeds
    - serpapi_xray

providers:
  brightdata_posts:
    adapter: "pulse_ingest.adapters.brightdata:BrightDataPostsAdapter"
    branch: "sustainable"
    enabled: true
    monthly_credit_cap: 4900        # 100% of 5K free tier dedicated to LinkedIn posts (100-credit buffer)
    dataset_id: "gd_lyy3tktm25m4avu764"
    sdk_options:
      auto_create_zones: false      # CRITICAL: Prevents crash on cardless free accounts

  apify_profile:
    adapter: "pulse_ingest.adapters.apify_profile:ApifyProfileAdapter"
    branch: "sustainable"
    enabled: true
    monthly_credit_cap: 4.50        # USD cap inside $5/mo free tier
    actor_id: "apimaestro~linkedin-profile-posts"
    fallback_actor_id: "harvestapi~linkedin-profile-posts"

  serpapi_xray:
    adapter: "pulse_ingest.adapters.serpapi_xray:SerpApiXrayAdapter"
    branch: "sustainable"
    enabled: true
    monthly_credit_cap: 240         # Inside 250/mo free tier

  crustdata_seeds:
    adapter: "pulse_ingest.adapters.crustdata:CrustdataSeedAdapter"
    branch: "burst"                 # Flip enabled: false after initial seed bootstrap
    enabled: true
    lifetime_credit_cap: 18.00      # USD cap inside $20 one-time free trial

  datamagnet_activity:
    adapter: "pulse_ingest.adapters.datamagnet:DatamagnetAdapter"
    branch: "burst"
    enabled: false                  # Wired & tested, disabled by default (10 free credits)
    lifetime_credit_cap: 9
```

### B. Strict Backward-Compatibility Contract (`BasePostAdapter`)

Every provider adapter must implement one uniform interface and output canonical Pydantic DTOs (`CanonicalPost` / `CanonicalSeed`):

```python
class BasePostAdapter(Protocol):
    provider_name: str
    branch: Literal["sustainable", "burst"]

    def fetch_entity_posts(
        self,
        entity_urls: list[str],
        start_date: str | None = None,
        end_date: str | None = None,
        max_pages: int = 1,
    ) -> AdapterBatchResult:
        """
        MUST:
        1. Save untouched raw JSON to outputs/bronze/raw_responses/{provider}/{run_id}/.
        2. Return normalized list[CanonicalPost] + list[FailedEntityError] + credits_used.
        3. Never raise unhandled vendor-specific exceptions past the adapter boundary;
           map them to QuotaExhaustedError, RateLimitError, or ProviderDownError.
        """
```

### C. Router Failover Rules (`src/pulse_ingest/core/router.py`)

1. **Pre-Flight Credit Check:** Before dispatching a batch, query SQLite `vendor_usage` for the current `month_key` (or lifetime total for `burst` providers) and confirm `credits_used < credit_cap`.

2. **Automatic Failover:** If Provider 1 raises `QuotaExhaustedError` or trips its circuit breaker ($5$ consecutive `429`/`5xx` errors), the router logs a warning and seamlessly routes the remaining queue to Provider 2 in `post_harvest_order`.

3. **Zero Downstream Impact:** Because every adapter emits identical `CanonicalPost` objects, `state_db.py`, `hygiene.py`, `icp_scorer.py`, and `exporter.py` **never import vendor SDKs or branch on vendor names**.

## 4. Source Attribution & Transparency Logging

To give both your team and the client full visibility into what each API contributed (without breaking the teammate's frozen 18-column CSV):

1. **Bronze SQLite Provenance Columns (Additive Migration):**

   * On `raw_posts`: add `source_vendor TEXT`, `provider_branch TEXT`, `first_seen_vendor TEXT`, `last_updated_vendor TEXT`, `adapter_version TEXT`.

   * On `seed_entities`: add `source_vendor TEXT`, `provider_branch TEXT`.

   * New table `vendor_usage`: `(month_key, provider_name, credits_used, records_fetched, failed_calls, updated_at)`.

2. **Silver Export (100% Backward Compatible):**

   * Keep `outputs/silver/stage2_enrich_and_rank.csv` at the **exact 18 columns** by default.

   * Automatically emit a companion transparency artifact: `outputs/silver/provider_attribution_report.json` (and print a summary table on `pulse status` and `pulse export-silver`) showing:

     * Posts discovered/enriched per vendor & branch (`sustainable` vs. `burst`)

     * Clean Silver yield % vs. Junk % per vendor

     * Credits consumed vs. remaining monthly/lifetime cap

   * Support an optional CLI flag `--include-provenance` that appends `source_vendor` and `provider_branch` as columns 19–20 only when explicitly requested.

## 5. Senior Dev Red Flags: What Could Go Wrong & How to Engineer Against It

Multi-provider scraping pipelines fail in subtle ways that single-vendor scripts never hit. Explicitly guard against these **10 critical red flags**:

| \# | Red Flag / Failure Mode | What Breaks in Production | Mandatory Engineering Mitigation |
| :--- | :--- | :--- | :--- |
| **1** | **Bright Data SDK Known Production Bugs** | (a) `brightdata-sdk` crashes on cardless free accounts trying to auto-create zones; (b) batch responses return out of order, causing `result.url` to mismatch `result.data`. | Always initialize with `auto_create_zones=False`. **Never** map results by list index or `result.url`; extract the post/profile URL strictly from inside the returned JSON record (`row["url"]` / `row["input"]["url"]`). |
| **2** | **Accidental Cross-Product Credit Drain** | Because Bright Data's 5,000 free monthly credits are pooled across all products, accidentally triggering SERP or Web Unlocker calls silently drains your LinkedIn post budget. | Keep `brightdata_serp` excluded in V2, enforce `monthly_credit_cap: 4900` in `vendor_usage`, and restrict the Bright Data API token permissions to Web Scraper API only if supported in the dashboard. |
| **3** | **Cross-Vendor "Zero-Overwrite" Clobbering** | Bright Data fetches a post with `reposts=42, author_headline="VP GTM"`. Later, Apify re-fetches the same `post_id` but fails to parse reposts and returns `reposts=0, author_headline=""`. A naive `UPSERT` destroys good data! | Write **monotonic / non-destructive SQLite `UPSERT`s**: use `MAX(existing.reactions, excluded.reactions)` for engagement metrics and `COALESCE(NULLIF(excluded.author_headline, ''), existing.author_headline)` for text/metadata fields. |
| **4** | **Cross-Vendor Engagement Definition Drift** | Vendor A reports `likes` (thumbs-up only) while Vendor B reports `total_reactions` (likes + celebrate + insightful), skewing `engagement_score` across vendors. | Map every adapter explicitly to **total reactions** (verify on the same 5 benchmark posts across Bright Data & Apify and log any delta $> 5\%$ in `pulse benchmark`). |
| **5** | **Poison-Pill Batch Failures** | Sending 50 profile URLs in one Bright Data/Apify batch where 1 URL is deleted/private (`404`) causes an unhandled exception that discards the 49 valid profiles. | Parse batch responses **item-by-item**, isolating error objects (`row.get("error")` or missing `post_id`) into `FailedEntityError` while still committing all valid records. |
| **6** | **Trial Expiration "Zombie" Crashes** | A `burst` provider (e.g., Crustdata or Coresignal) runs out of one-time credits or expires after 7 days, crashing the client's automated weekly cron job. | Default scheduled runs to `pulse harvest --branch sustainable`. Treat `QuotaExhaustedError` on any `burst` provider as a clean warning + auto-skip, never a fatal exit code. |
| **7** | **SQLite `OperationalError: database is locked`** | Running async concurrent fetches across Bright Data + Apify while writing directly to SQLite from multiple coroutines triggers write-lock crashes. | Enable `PRAGMA journal_mode=WAL; PRAGMA busy_timeout=15000;` and route all DB writes through a single serialized async writer queue (`asyncio.Queue`) or per-batch synchronous commit. |
| **8** | **Canonical Slug Mismatch Across Vendors** | Crustdata returns `https://www.linkedin.com/in/Jane-Doe/` while Apify returns `https://uk.linkedin.com/in/jane-doe?trk=public`, causing duplicate seed rows and double-scraping. | Enforce a single shared `canonicalize_entity_url()` utility (lowercase, strip protocol/subdomains/query/trailing slash $\rightarrow$ `in/jane-doe` or `company/clay-hq`) **before** any DB insert or lookup. |
| **9** | **Silent Billing / Overage Runaway** | If the client later attaches a payment method to Bright Data or Apify, a bug in pagination or retry loops can burn hundreds of dollars overnight. | Require `--max-credits` on every `pulse harvest` invocation (hard default `500` if omitted) and abort immediately when `run_credits_used >= max_credits`. |
| **10** | **Raw JSON Bloat & Secret Leakage** | Saving thousands of raw Bronze JSON payloads uncompressed fills disks; committing `.env` or API tokens in raw response headers leaks credentials. | Gzip Bronze payloads (`*.json.gz`), strip auth headers before logging, and add `outputs/` and `.env` to `.gitignore` with a pre-commit check. |

## 6. Assistant Implementation Roadmap (Ordered)

1. **Audit Existing Repo:** Inspect existing files, run `pytest`, and document what already exists vs. what needs extending.

2. **Add `configs/providers.yaml` & `vendor_usage` Table:** Implement additive SQLite migration (safe on existing `v2_state.sqlite`) with per-provider monthly/lifetime cap tracking and non-destructive `UPSERT` logic.

3. **Implement Core Active Adapters (Branch A + B):**

   * `brightdata.py` (Web Scraper API — `auto_create_zones=False`, safe batch parsing, full $4,900$-credit cap)

   * `apify_profile.py` (overflow/secondary with fallback actor)

   * `serpapi_xray.py` (existing discovery wrapped in `BaseSeedAdapter`)

   * `crustdata.py` (Branch B seed discovery) + keep `datamagnet.py` wired (`enabled: false` by default).

4. **Build `ProviderRouter` & Provenance Report:** Wire `--branch sustainable|all|burst` into `pulse harvest` and emit `outputs/silver/provider_attribution_report.json` on `pulse export-silver`.

5. **Add Unit Tests for Red Flags:** Add tests specifically verifying (a) per-provider monthly/lifetime cap enforcement, (b) non-destructive `UPSERT` (zero-overwrite protection), (c) poison-pill batch isolation, (d) canonical slug normalization, and (e) automatic failover when Primary raises `QuotaExhaustedError`.