# Stage 2 Implementation Spec: Lean Text-Only Schema & Repost-Aware Filtering

**Target Output Files:**
1. `stage2_enrich_and_rank.csv` (Primary handoff for Client AI Agent, BERTopic, LLM, and GNN tracks)
2. `stage2_enrich_and_rank.json` (Identical records in JSON format for direct AI agent ingestion)
3. `junk_posts.csv` (Sidecar log of filtered noise/job spam so nothing is silently lost)

---

## 1. V1 Scope & Key Design Decisions

To keep the 2-week POC fast, demonstrable, and runnable within free-tier API limits (SerpAPI/SerperAPI + cookieless Apify), this spec trims the 35+ Bright Data fields down to **18 core columns**:

* **Text-Only Focus:** Drop all media URLs, image/PDF OCR, and video transcription for V1. Every feature is derived purely from post text, author metadata, and engagement counts.
* **Single-Pass Free-Tier Friendly:** All 18 columns can be populated in **one pass** from the Apify post response + local Python regex. No secondary profile-scraping API calls are required for V1.
* **Keep & Classify All Reposts:** Because reposts are valuable signals of what industry leaders endorse—and the client is interested in reposts generally—**do not drop reposts**. Instead, keep all of them and explicitly label them via `post_type` (`original`, `repost_with_thoughts`, `pure_repost`) so the client and downstream models can include, exclude, or analyze them separately.

---

## 2. Accepted Lean Schema (`stage2_enrich_and_rank.csv`)

Every row represents one unique LinkedIn post or repost.

| # | Column Name | Type | Nullable | How to Populate | Downstream Purpose |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 1 | `post_id` | string | No | LinkedIn Activity ID extracted via regex (`activity-(\d+)`) or Apify URN | Primary key for deduplication & GNN `Post` node ID |
| 2 | `post_url` | string | No | Clean canonical URL (strip `?` tracking query parameters) | Client verification & AI agent citations |
| 3 | `published_at` | string (ISO-8601) | No | UTC timestamp from Apify (fallback to SERP date if missing) | Chronological train/val/test split & BERTopic `topics_over_time()` |
| 4 | `post_type` | enum | No | `original`, `repost_with_thoughts`, or `pure_repost` (see Section 3) | Lets client & ML tracks slice original posts vs. commentary vs. pure reshares |
| 5 | `full_text` | string | No | Cleaned primary text of the post (for pure reposts, the shared post's text) | Core input for OpenAI embeddings, BERTopic, and LLM taxonomy/sentiment |
| 6 | `repost_thoughts` | string | Yes | Reposter's added commentary when `post_type == "repost_with_thoughts"`; empty otherwise | Preserves executive commentary separately from the shared post's body |
| 7 | `hashtags` | string | Yes | Pipe-separated lowercase hashtags extracted from text (e.g., `aiagents\|gtm\|b2b`) | Explicit `Post <-> Hashtag` edges for the GNN track |
| 8 | `author_name` | string | No | Public display name of the poster/reposter | Human-readable attribution in client reports |
| 9 | `author_profile_url` | string | No | Public LinkedIn profile/company URL (cleaned of query params) | Unique `Author` node ID for GNN & future join key |
| 10 | `author_headline` | string | Yes | Raw LinkedIn headline from Apify (e.g., *"VP of Marketing @ Acme \| B2B GTM"*) | Context for LLM & raw input for seniority/ICP regex |
| 11 | `author_seniority` | enum | No | `C-Suite/Founder`, `VP/SVP`, `Director/Head`, `Practitioner`, `Company`, or `Unknown` | Bright Data-style executive filtering without extra API calls |
| 12 | `author_icp_tier` | enum | No | `Tier_1_Leader`, `Tier_2_Practitioner`, or `Tier_3_Other` | Solves client's "keyword noise" problem by flagging true B2B/GTM/AI leaders |
| 13 | `reactions` | int | No | Total reactions/likes count (default `0`) | Raw engagement metric |
| 14 | `comments` | int | No | Total comments count (default `0`) | Strongest signal of B2B discussion |
| 15 | `reposts` | int | No | Total reposts/shares count (default `0`) | Strongest signal of virality/endorsement |
| 16 | `engagement_score` | float | No | Weighted score: $\text{reactions} + (3 \times \text{comments}) + (5 \times \text{reposts})$ | Primary ranking metric for top posts |
| 17 | `velocity_score` | float | No | Age-normalized momentum: $\frac{\text{engagement\_score}}{\max(\text{days\_since\_posted},\ 1)}$ | Surfaces fast-rising recent trends over older posts |
| 18 | `engagement_tier` | enum | No | `Top_10_Pct`, `Top_25_Pct`, `Mid`, or `Low` (computed via dataset percentiles) | Clean classification target for GNN & Hybrid Ranker |

---

## 3. Repost Handling & Text Separation Logic

Implement the following exact decision tree when parsing each raw Apify JSON record:

1. **Check if the record is a repost** (using the actor's repost flag, e.g., `isRepost`, `reposted`, or presence of a nested `originalPost` / `resharedPost` object).
2. **If NOT a repost:**
   * `post_type` = `"original"`
   * `full_text` = cleaned post text
   * `repost_thoughts` = `""`
3. **If IS a repost WITH added commentary** (reposter's own text is non-empty and $\ge 20$ characters after stripping whitespace/URLs):
   * `post_type` = `"repost_with_thoughts"`
   * `repost_thoughts` = cleaned commentary written by the reposter
   * `full_text` = cleaned text of the underlying shared post (if the actor does not return the underlying post text separately, store the reposter's text in `full_text` and leave a flag or duplicate cleanly so `full_text` is never empty)
4. **If IS a repost WITHOUT commentary** (or commentary is $< 20$ characters, e.g., just *"Great read!"* or empty):
   * `post_type` = `"pure_repost"`
   * `repost_thoughts` = `""`
   * `full_text` = cleaned text of the underlying shared post

> **Rule:** Never leave `full_text` empty for any row in `stage2_enrich_and_rank.csv`. If a pure repost has no retrievable underlying text at all (completely blank), route it to `junk_posts.csv` with `junk_reason = "empty_text"`.

---

## 4. Ordered Cleaning, Filtering & Scoring Directions

Implement these steps in exact sequence inside `stage2_enrich_and_rank.py`:

### Step 1: Deduplication
* Extract `post_id` from the URL or URN.
* Deduplicate on `post_id`, keeping the record with the highest `reactions` count (or most recent scrape).
* Strip all URL query strings (`?utm_...`, `?trk=...`) from `post_url` and `author_profile_url`.

### Step 2: Text Normalization (Text-Only Hygiene)
* Normalize Unicode whitespace, collapse 3+ consecutive newlines into `\n\n`, and strip zero-width characters.
* Extract all `#hashtags` via regex (`#([A-Za-z0-9_]+)`), lowercase them, deduplicate, and join with `|` into the `hashtags` column.
* **Keep the natural text readable** inside `full_text` (do not stem, lemmatize, or remove stopwords—OpenAI embeddings, BERTopic, and LLMs need natural sentence structure).

### Step 3: Hard Junk Filter (Route to `junk_posts.csv`)
Move a post to `junk_posts.csv` (with a `junk_reason` column) **only** if it fails these basic hygiene checks:
* `full_text` is empty or $< 60$ characters (unless `post_type == "repost_with_thoughts"` and `len(repost_thoughts) >= 60`).
* Post is obvious job-listing spam: matches regex `\b(we are hiring|we're hiring|apply now|job opening|hiring for a|dm me your resume)\b` (case-insensitive) **and** does not mention strategy/AI/GTM terms.
* Non-English posts (optional: apply `langdetect` if mixed-language noise appears in the scrape).

### Step 4: Author Seniority & ICP Tier Tagging (No Extra API Calls)
Parse `author_headline` (lowercased) using regex to populate `author_seniority` and `author_icp_tier`:

* **`author_seniority` rules (first match wins):**
  1. `Company`: if Apify flags author as a company page (`author_type == "company"`) or URL contains `/company/`.
  2. `C-Suite/Founder`: matches `\b(ceo|cmo|cro|cto|coo|cfo|chief|founder|co-founder|cofounder|owner|president|managing partner)\b`
  3. `VP/SVP`: matches `\b(svp|evp|vp|vice president)\b`
  4. `Director/Head`: matches `\b(head of|director|principal|partner|lead)\b`
  5. `Practitioner`: headline is non-empty but does not match senior titles above.
  6. `Unknown`: headline is missing/empty.

* **`author_icp_tier` rules:**
  * Define **Domain Regex**: `\b(gtm|go-to-market|go to market|b2b|marketing|growth|revops|revenue|demand gen|product marketing|sales|ai|agentic|llm|automation|saas)\b`
  * `Tier_1_Leader`: `author_seniority` is in `{C-Suite/Founder, VP/SVP, Director/Head}` **AND** `author_headline` matches Domain Regex.
  * `Tier_2_Practitioner`: `author_headline` matches Domain Regex (any seniority) **OR** `author_seniority == "Company"` with Domain Regex match.
  * `Tier_3_Other`: everything else.

> **Important:** Keep `Tier_1_Leader`, `Tier_2_Practitioner`, and `Tier_3_Other` in `stage2_enrich_and_rank.csv` for the initial demo so the client can *see* the filter working (e.g., comparing engagement of Tier 1 Leaders vs. Tier 3 Noise). Downstream models can filter `df[df["author_icp_tier"].isin(["Tier_1_Leader", "Tier_2_Practitioner"])]` in one line.

### Step 5: Engagement Scoring, Velocity & Ranking
1. Cast `reactions`, `comments`, `reposts` safely to integers (`0` if null).
2. Calculate:
   $$\text{engagement\_score} = \text{reactions} + (3 \times \text{comments}) + (5 \times \text{reposts})$$
3. Calculate `days_since_posted` = $(\text{now\_utc} - \text{published\_at})$ in days, clamped to $\ge 1.0$.
4. Calculate:
   $$\text{velocity\_score} = \text{round}\left(\frac{\text{engagement\_score}}{\max(\text{days\_since\_posted},\ 1.0)},\ 2\right)$$
5. Assign `engagement_tier` using percentiles of `engagement_score` across the cleaned dataset:
   * $\ge 90\text{th}$ percentile $\rightarrow$ `"Top_10_Pct"`
   * $75\text{th}$ to $89\text{th}$ percentile $\rightarrow$ `"Top_25_Pct"`
   * $40\text{th}$ to $74\text{th}$ percentile $\rightarrow$ `"Mid"`
   * $< 40\text{th}$ percentile $\rightarrow$ `"Low"`
6. Sort final DataFrame descending by `engagement_score` (tie-break by `velocity_score`) and export to both `stage2_enrich_and_rank.csv` (UTF-8, `index=False`) and `stage2_enrich_and_rank.json` (`orient="records"`, `indent=2`).

---

## 5. Acceptance Checklist (Before Handing Off to Team)

Your assistant should verify these 6 checks and print a quick summary report at the end of the script run:

- [ ] **Zero duplicate `post_id`s** in `stage2_enrich_and_rank.csv`.
- [ ] **Zero empty `full_text` rows** in the main CSV.
- [ ] **Exact 18 columns** in the exact order listed in Section 2.
- [ ] **Repost distribution printed** (count of `original` vs. `repost_with_thoughts` vs. `pure_repost`).
- [ ] **ICP Tier distribution printed** (count of `Tier_1_Leader`, `Tier_2_Practitioner`, `Tier_3_Other`).
- [ ] **Top 5 preview printed** showing `author_name`, `author_seniority`, `post_type`, `engagement_score`, and `velocity_score`.

---

## 6. Explicitly Deferred to Phase 2 (Do Not Build in V1)

To protect the 2-week timeline, do **not** implement these yet:
* Media downloads, carousel PDF parsing, image OCR, or video transcription.
* Secondary 2-hop Apify profile scraping for `author_followers`, full work history, or company headcount.
* Comment-thread scraping (scraping the actual text of individual user comments under each post).