import argparse
import json
import os
import re
from pathlib import Path

import requests
from dotenv import load_dotenv

from record_utils import canonical_url, merge_records_by_url

PROJECT_DIR = Path(__file__).resolve().parent
load_dotenv(PROJECT_DIR / ".env")

SERPAPI_KEY = os.getenv("SERPAPI_KEY", "")
SERPAPI_URL = "https://serpapi.com/search.json"

QUERIES = (
    'site:linkedin.com/posts "AI agents" marketing',
    'site:linkedin.com/posts "agentic AI" marketing OR sales',
    'site:linkedin.com/posts "AI" "go-to-market" OR GTM',
    'site:linkedin.com/posts "generative AI" marketing strategy',
    'site:linkedin.com/posts "AI marketing" automation',
)


def search_results(query: str, page: int, time_window: str) -> list[dict]:
    params = {
        "api_key": SERPAPI_KEY,
        "engine": "google",
        "q": query,
        "num": 20,
        "start": (page - 1) * 20,
        "tbs": time_window,
    }
    response = requests.get(SERPAPI_URL, params=params, timeout=30)
    if not response.ok:
        details = response.text.replace(SERPAPI_KEY, "[redacted]")
        raise RuntimeError(
            f"SerpAPI request failed with HTTP {response.status_code}: {details}"
        )

    data = response.json()
    if "error" in data:
        if "hasn't returned any results" in data["error"].lower():
            return []
        raise RuntimeError(f"SerpAPI request failed: {data['error']}")
    return data.get("organic_results", [])


def discover_linkedin_urls(
    query: str, pages: int = 2, time_window: str = "qdr:y"
) -> list[dict]:
    candidates = []

    for page in range(1, pages + 1):
        results = search_results(query, page, time_window)
        if not results:
            break

        for item in results:
            url = item.get("link", "")
            if "linkedin.com/posts/" not in url:
                continue

            url = canonical_url(url)

            activity_match = re.search(r"activity-(\d+)", url)
            activity_id = activity_match.group(1) if activity_match else url
            snippet = item.get("snippet", "")
            reaction_match = re.search(
                r"(\d[\d,]*)\s+reaction", snippet, re.IGNORECASE
            )
            estimated_reactions = (
                int(reaction_match.group(1).replace(",", ""))
                if reaction_match
                else None
            )

            candidates.append(
                {
                    "activity_id": activity_id,
                    "url": url,
                    "title": item.get("title", ""),
                    "snippet": snippet,
                    "serp_date": item.get("date"),
                    "serp_est_reactions": estimated_reactions,
                    "search_query": query,
                    "search_window": time_window,
                }
            )

    return candidates


def main() -> None:
    parser = argparse.ArgumentParser(description="Discover public LinkedIn posts.")
    parser.add_argument("--pages", type=int, default=2, help="Pages per search query.")
    parser.add_argument(
        "--time-window",
        default="qdr:y",
        help="Google date filter, e.g. qdr:m, qdr:y, or omit with an empty value.",
    )
    args = parser.parse_args()
    if args.pages < 1:
        parser.error("--pages must be at least 1")
    if not SERPAPI_KEY or SERPAPI_KEY == "YOUR_SERPAPI_KEY":
        raise SystemExit("Set SERPAPI_KEY in the project .env file or environment.")

    discovered = []
    for query in QUERIES:
        discovered.extend(
            discover_linkedin_urls(query, args.pages, args.time_window)
        )

    output_path = PROJECT_DIR / "stage1_candidates.json"
    existing = []
    if output_path.exists():
        with output_path.open(encoding="utf-8") as file:
            existing = json.load(file)
        if not isinstance(existing, list):
            raise RuntimeError(f"{output_path.name} must contain a JSON array.")

    candidates, stats = merge_records_by_url(
        existing, discovered, merge_provenance=True
    )
    output_path.write_text(
        json.dumps(candidates, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    print(
        f"Search returned {len(discovered)} candidate occurrences across "
        f"{len(QUERIES)} queries. Duplicate URLs flagged: "
        f"{stats['duplicate_incoming']} within this run, "
        f"{stats['overlap_existing']} already stored, "
        f"{stats['duplicate_existing']} duplicate rows removed from the stored "
        f"file. Appended/merged into {stats['unique_total']} unique candidates "
        f"-> {output_path.name}"
    )


if __name__ == "__main__":
    main()
