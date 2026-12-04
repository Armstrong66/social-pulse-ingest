import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests
from dotenv import load_dotenv

from record_utils import canonical_url, merge_records_by_url

PROJECT_DIR = Path(__file__).resolve().parent
load_dotenv(PROJECT_DIR / ".env")

APIFY_TOKEN = os.getenv("APIFY_TOKEN", "")
ACTOR_ID = "practicaltools~apify-linkedin-post-scraper"
APIFY_URL = f"https://api.apify.com/v2/actors/{ACTOR_ID}/run-sync-get-dataset-items"
OUTPUT_COLUMNS = [
    "author",
    "url",
    "published_at",
    "full_text",
    "reactions",
    "comments",
    "reposts",
    "engagement_score",
    "velocity_score",
]


def enrich_posts(
    urls: list[str],
    batch_size: int,
    min_chars: int,
    existing_posts: list[dict],
) -> list[dict]:
    posts = []
    for start in range(0, len(urls), batch_size):
        batch = urls[start : start + batch_size]
        payload = {
            "urls": [{"url": url} for url in batch],
            "maxConcurrency": 1,
            "proxyConfiguration": {"useApifyProxy": True},
        }
        response = requests.post(
            APIFY_URL,
            headers={"Authorization": f"Bearer {APIFY_TOKEN}"},
            json=payload,
            timeout=300,
        )
        if not response.ok:
            details = response.text.replace(APIFY_TOKEN, "[redacted]")
            raise RuntimeError(
                f"Apify actor request failed for batch {start // batch_size + 1} "
                f"with HTTP {response.status_code}: {details}"
            )
        batch_posts = response.json()
        if not isinstance(batch_posts, list):
            raise RuntimeError(
                f"Apify returned an unexpected response for batch "
                f"{start // batch_size + 1}."
            )
        if any(not post.get("url") for post in batch_posts):
            if len(batch) != 1 or len(batch_posts) != 1:
                raise RuntimeError(
                    "Apify omitted post URLs. Set --batch-size 1 so each "
                    "result can be paired unambiguously with its input URL."
                )
            batch_posts[0]["url"] = batch[0]

        posts.extend(batch_posts)
        print(f"Enriched {min(start + len(batch), len(urls))}/{len(urls)} candidates.")
        score_and_export(
            posts, min_chars=min_chars, existing_posts=existing_posts
        )
    return posts


def score_and_export(
    raw_posts: list[dict],
    min_chars: int = 120,
    existing_posts: list[dict] | None = None,
) -> int:
    merged_posts, duplicate_stats = merge_records_by_url(
        existing_posts or [], raw_posts
    )
    cleaned = []
    now = datetime.now(timezone.utc)

    for post in merged_posts:
        text = (post.get("text") or post.get("full_text") or "").strip()
        if len(text) < min_chars:
            continue

        reactions_obj = post.get("reactions", 0)
        reactions = (
            sum(reactions_obj.values())
            if isinstance(reactions_obj, dict)
            else int(reactions_obj or 0)
        )
        comments_obj = post.get("comments", [])
        comments = (
            len(comments_obj)
            if isinstance(comments_obj, list)
            else int(comments_obj or 0)
        )
        reposts = int(post.get("reposts", 0) or 0)
        engagement_score = reactions + (3 * comments) + (5 * reposts)

        pub_date = post.get("date") or post.get("published_at")
        days_old = 2.0
        if pub_date:
            try:
                dt = datetime.fromisoformat(str(pub_date).replace("Z", "+00:00"))
                days_old = max((now - dt).total_seconds() / 86400.0, 1.0)
            except ValueError:
                pass

        cleaned.append(
            {
                "author": post.get("author", "Unknown"),
                "url": canonical_url(post.get("url")),
                "published_at": pub_date,
                "full_text": text,
                "reactions": reactions,
                "comments": comments,
                "reposts": reposts,
                "engagement_score": engagement_score,
                "velocity_score": round(engagement_score / days_old, 2),
            }
        )

    dataframe = pd.DataFrame(cleaned, columns=OUTPUT_COLUMNS)
    if not dataframe.empty:
        dataframe = dataframe.sort_values(
            by="engagement_score", ascending=False
        ).reset_index(drop=True)

    dataframe.to_csv(PROJECT_DIR / "top_linkedin_posts.csv", index=False)
    dataframe.to_json(
        PROJECT_DIR / "top_linkedin_posts.json",
        orient="records",
        indent=2,
        force_ascii=False,
    )
    print(
        f"Exported {len(dataframe)} ranked posts -> "
        "top_linkedin_posts.csv & top_linkedin_posts.json"
    )
    print(
        "Duplicate URLs flagged: "
        f"{duplicate_stats['duplicate_incoming']} within this run, "
        f"{duplicate_stats['overlap_existing']} already stored, "
        f"{duplicate_stats['duplicate_existing']} duplicate rows removed "
        "from the stored file."
    )
    if not dataframe.empty:
        print(
            dataframe[
                [
                    "reactions",
                    "comments",
                    "engagement_score",
                    "velocity_score",
                ]
            ].head(5).to_string(index=False)
        )
    return len(dataframe)


def main() -> None:
    parser = argparse.ArgumentParser(description="Enrich and rank discovered posts.")
    parser.add_argument(
        "--limit",
        type=int,
        default=25,
        help="Maximum posts to send to Apify; use 0 for all discovered posts.",
    )
    parser.add_argument(
        "--min-chars",
        type=int,
        default=120,
        help="Minimum post text length to include in the ranked exports.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=1,
        help="URLs per synchronous Apify run; 1 also guarantees URL attribution.",
    )
    parser.add_argument(
        "--offset",
        type=int,
        default=0,
        help="Skip this many candidates before selecting URLs.",
    )
    parser.add_argument(
        "--append-existing",
        action="store_true",
        help="Legacy no-op; existing results are now always appended and deduplicated.",
    )
    parser.add_argument(
        "--refresh-existing",
        action="store_true",
        help="Re-enrich candidates already present in the ranked output.",
    )
    args = parser.parse_args()
    if args.limit < 0:
        parser.error("--limit cannot be negative")
    if args.min_chars < 0:
        parser.error("--min-chars cannot be negative")
    if args.batch_size < 1:
        parser.error("--batch-size must be at least 1")
    if args.offset < 0:
        parser.error("--offset cannot be negative")
    if not APIFY_TOKEN or APIFY_TOKEN == "YOUR_APIFY_TOKEN":
        raise SystemExit("Set APIFY_TOKEN in the project .env file or environment.")

    candidates_path = PROJECT_DIR / "stage1_candidates.json"
    with candidates_path.open(encoding="utf-8") as file:
        candidates = json.load(file)

    candidates = candidates[args.offset :]
    existing_path = PROJECT_DIR / "top_linkedin_posts.json"
    csv_path = PROJECT_DIR / "top_linkedin_posts.csv"
    existing_posts = []
    if existing_path.exists():
        with existing_path.open(encoding="utf-8") as file:
            existing_posts = json.load(file)
        if not isinstance(existing_posts, list):
            raise RuntimeError(f"{existing_path.name} must contain a JSON array.")
    elif csv_path.exists():
        csv_frame = pd.read_csv(csv_path)
        for column in ("reactions", "comments", "reposts"):
            if column in csv_frame:
                csv_frame[column] = csv_frame[column].fillna(0)
        for column in ("author", "url", "published_at", "full_text"):
            if column in csv_frame:
                csv_frame[column] = csv_frame[column].fillna("")
        existing_posts = csv_frame.to_dict(orient="records")

    enriched_urls = {
        canonical_url(post.get("url"))
        for post in existing_posts
        if canonical_url(post.get("url"))
    }
    candidates = candidates[args.offset :]
    if not args.refresh_existing:
        candidates = [
            candidate
            for candidate in candidates
            if canonical_url(candidate.get("url")) not in enriched_urls
        ]
    selected = candidates if args.limit == 0 else candidates[: args.limit]
    urls = [candidate["url"] for candidate in selected]
    if not urls:
        score_and_export([], existing_posts=existing_posts)
        print(
            "No new candidate URLs to enrich. Existing ranked CSV/JSON rows "
            "were retained and deduplicated."
        )
        return

    print(
        f"Sending {len(urls)} new candidates to Apify; "
        f"{len(enriched_urls)} candidate URLs already have ranked results."
    )

    enrich_posts(
        urls,
        batch_size=args.batch_size,
        min_chars=args.min_chars,
        existing_posts=existing_posts,
    )


if __name__ == "__main__":
    main()
