# Fixing the Stage 2 Apify Block: Drop-In Actor Replacements

## Why `practicaltools~apify-linkedin-post-scraper` Failed

The error:
```text
page.waitForSelector: Timeout 10000ms exceeded. - waiting for locator('main') to be visible
```
confirms that `practicaltools~apify-linkedin-post-scraper` is a **Playwright browser-based scraper**. When it opens a public `/posts/` URL without cookies, LinkedIn serves an authwall/sign-in redirect instead of the post DOM, so the `<main>` element never renders.

To unblock Stage 2 cleanly without using LinkedIn cookies, switch to an **API-backed cookieless actor** rather than a headless-browser actor.

---

## Option 1 (Best Drop-In for Your Stage 1 SerpAPI URLs): `apimaestro~linkedin-post-detail`

This is the cleanest 1-to-1 replacement if you want to keep your exact Stage 1 (SerpAPI/SerperAPI URL discovery) $\rightarrow$ Stage 2 (URL enrichment) pipeline.

* **Actor ID:** `apimaestro~linkedin-post-detail`
* **Why it works:** Uses backend endpoints instead of fragile Playwright `<main>` DOM scraping. No cookies or login required.
* **Batch Support:** Accepts an array of full LinkedIn post URLs (or bare Activity IDs) in `post_urls`.
* **Cost:** ~$5.00 per 1,000 posts (**~$0.12 for 25 candidates**, easily covered by Apify's $5/month free credit).
* **Schema Fit:** Returns `post.id`, `post.url`, `post.created_at`, `post.text`, `author.name`, `author.headline`, `author.profile_url`, and engagement metrics (reactions breakdown, comments, shares)—mapping directly to your 18-column Stage 2 spec.

### Drop-In Python Update for `stage2_enrich_and_rank.py`

Replace `ACTOR_ID` and `enrich_posts()` with the following:

```python
import os
import requests

APIFY_TOKEN = os.getenv("APIFY_TOKEN", "YOUR_APIFY_TOKEN")
ACTOR_ID = "apimaestro~linkedin-post-detail"
APIFY_URL = (
    f"https://api.apify.com/v2/actors/{ACTOR_ID}"
    f"/run-sync-get-dataset-items?token={APIFY_TOKEN}"
)

def enrich_posts(urls: list[str]) -> list[dict]:
    # apimaestro~linkedin-post-detail expects "post_urls" (not "urls")
    payload = {
        "post_urls": urls
    }
    resp = requests.post(APIFY_URL, json=payload, timeout=300)
    resp.raise_for_status()
    return resp.json()
```

### Quick Field-Mapping Note (`apimaestro` Nested Structure)
Unlike flat actors, `apimaestro~linkedin-post-detail` nests fields under `post` and `author`. Update your parser keys accordingly:
* **Post ID:** `item.get("post", {}).get("id")`
* **Full Text:** `item.get("post", {}).get("text")`
* **Published Date:** `item.get("post", {}).get("created_at", {}).get("date")`
* **Author Name:** `item.get("author", {}).get("name")`
* **Author Headline:** `item.get("author", {}).get("headline")`
* **Author Profile URL:** `item.get("author", {}).get("profile_url")`

---

## Option 2 (Best Backup for Post URLs + Repost Originals): `data_minds~post-reshares-reposts-scraper-for-linkedin-no-cookies`

If you want explicit original-post extraction for pure reposts directly from your SerpAPI URL list:

* **Actor ID:** `data_minds~post-reshares-reposts-scraper-for-linkedin-no-cookies`
* **Why it works:** Accepts bulk public post URLs or IDs with auto proxy fallback, no cookies required, and explicitly separates `is_repost` along with the reshared original post text.
* **Cost:** Pay-per-event starting around $3.50 per 1,000 posts (failed/private URLs are not charged).

---

## Option 3 (Cheapest & Most Reliable Overall — Bypasses Stage 1 URL Lookups): `harvestapi~linkedin-post-search`

If you want maximum reliability and 3x more posts per dollar during the 2-week POC, skip URL-by-URL enrichment for LinkedIn and run your split Boolean queries directly through HarvestAPI:

* **Actor ID:** `harvestapi~linkedin-post-search` (4.7★, 53K+ runs)
* **Cost:** ~$1.50 to $2.00 per 1,000 posts (~2,500 posts on Apify's $5 free credit).
* **Why it's strong:** No cookies, no Playwright timeouts, natively returns full text, `author.headline`, reactions, comments, reposts, and supports `postedLimit: "month"` plus `authorsCompanies` / `authorUrls` filtering.

```python
ACTOR_ID = "harvestapi~linkedin-post-search"
APIFY_URL = (
    f"https://api.apify.com/v2/actors/{ACTOR_ID}"
    f"/run-sync-get-dataset-items?token={APIFY_TOKEN}"
)

payload = {
    "searchQueries": [
        '("AI agents" OR "agentic AI") AND ("marketing" OR "go-to-market")',
        '("AI in marketing" OR "GTM") AND "AI agents"',
    ],
    "postedLimit": "month",
    "maxPosts": 100,
    "sortBy": "relevance",
}
```

---

## Recommendation for Unblocking Right Now

1. **Immediate 2-minute fix:** Swap to **`apimaestro~linkedin-post-detail`** with `{"post_urls": demo_urls}` to unblock your 25 SerpAPI candidates right now.
2. **When scaling to 200–500 posts:** Switch to **`harvestapi~linkedin-post-search`** so you get higher throughput, lower cost (~$1.50/1k), and built-in company/author filtering without relying on Google X-ray indexing.