import argparse
import os
import re
import time
from pathlib import Path

import requests
from dotenv import load_dotenv

from record_utils import (
    canonical_url,
    extract_post_id,
    merge_records_by_url,
    read_json_records,
    write_json_records,
)

PROJECT_DIR = Path(__file__).resolve().parent
load_dotenv(PROJECT_DIR / ".env")

SERPAPI_KEY = os.getenv("SERPAPI_KEY", "")
SERPAPI_URL = "https://serpapi.com/search.json"
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}
REACTION_PATTERN = re.compile(r"(\d[\d,]*)\s+reaction", re.IGNORECASE)

QUERIES = (
    'site:linkedin.com/posts "AI agents" marketing',
    'site:linkedin.com/posts "agentic AI" (marketing OR sales)',
    'site:linkedin.com/posts "AI" ("go-to-market" OR GTM)',
    'site:linkedin.com/posts "generative AI" "marketing strategy"',
    'site:linkedin.com/posts "AI marketing" automation',
)


def _output_path() -> Path:
    return PROJECT_DIR / "outputs" / "stage1_candidates.json"


def _load_existing_candidates(output_path: Path) -> list[dict]:
    if output_path.exists():
        return read_json_records(output_path)
    legacy_path = PROJECT_DIR / "stage1_candidates.json"
    return read_json_records(legacy_path)


def search_results(
    query: str,
    page: int,
    time_window: str,
    session: requests.Session | None = None,
    max_attempts: int = 3,
) -> list[dict]:
    """Fetch one page of Google organic results via SerpAPI with retry on transient errors."""
    params: dict[str, object] = {
        "api_key": SERPAPI_KEY,
        "engine": "google",
        "q": query,
        "num": 20,
        "start": (page - 1) * 20,
    }
    if time_window:
        params["tbs"] = time_window

    client = session or requests
    last_error: Exception | None = None

    for attempt in range(1, max_attempts + 1):
        try:
            response = client.get(SERPAPI_URL, params=params, timeout=30)
        except requests.RequestException as exc:
            last_error = exc
            if attempt < max_attempts:
                time.sleep(2 ** (attempt - 1))
                continue
            raise RuntimeError(f"SerpAPI request failed: {exc}") from exc

        if response.status_code in RETRYABLE_STATUS_CODES and attempt < max_attempts:
            time.sleep(2 ** (attempt - 1))
            continue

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

    raise RuntimeError(f"SerpAPI request failed: {last_error}")


def discover_linkedin_urls(
    query: str,
    pages: int = 2,
    time_window: str = "qdr:y",
    session: requests.Session | None = None,
) -> list[dict]:
    """Search Google via SerpAPI and extract normalized LinkedIn post candidates."""
    candidates = []

    for page in range(1, pages + 1):
        results = search_results(query, page, time_window, session=session)
        if not results:
            break

        for item in results:
            raw_url = item.get("link", "")
            if "linkedin.com/posts/" not in raw_url:
                continue

            url = canonical_url(raw_url)
            activity_id = extract_post_id(url)
            snippet = item.get("snippet", "")
            reaction_match = REACTION_PATTERN.search(snippet)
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
        help="Google date filter, e.g. qdr:m, qdr:y, or empty string to omit.",
    )
    args = parser.parse_args()
    if args.pages < 1:
        parser.error("--pages must be at least 1")
    if not SERPAPI_KEY or SERPAPI_KEY == "YOUR_SERPAPI_KEY":
        raise SystemExit("Set SERPAPI_KEY in the project .env file or environment.")

    output_path = _output_path()
    existing = _load_existing_candidates(output_path)
    discovered: list[dict] = []
    print(
        f"Stage 1 config: queries={len(QUERIES)} | pages={args.pages} | "
        f"time_window={args.time_window or 'none'}"
    )

    stats = {
        "duplicate_existing": 0,
        "duplicate_incoming": 0,
        "overlap_existing": 0,
        "unique_total": len(existing),
    }

    with requests.Session() as session:
        try:
            for query in QUERIES:
                discovered.extend(
                    discover_linkedin_urls(
                        query, args.pages, args.time_window, session=session
                    )
                )
        finally:
            if discovered:
                candidates, stats = merge_records_by_url(
                    existing, discovered, merge_provenance=True
                )
                write_json_records(output_path, candidates)

    print(
        f"Search returned {len(discovered)} candidate occurrences across "
        f"{len(QUERIES)} queries. Duplicate URLs flagged: "
        f"{stats['duplicate_incoming']} within this run, "
        f"{stats['overlap_existing']} already stored, "
        f"{stats['duplicate_existing']} duplicate rows removed from the stored "
        f"file. Appended/merged into {stats['unique_total']} unique candidates "
        f"-> {output_path.relative_to(PROJECT_DIR)}"
    )


if __name__ == "__main__":
    main()
