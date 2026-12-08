import argparse
import calendar
import json
import os
import re
import sys
import time
import unicodedata
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests
from dotenv import load_dotenv

from record_utils import (
    atomic_write_text,
    canonical_url,
    extract_post_id,
    first_value,
    read_json_records,
    write_csv_with_fallback,
)

PROJECT_DIR = Path(__file__).resolve().parent
load_dotenv(PROJECT_DIR / ".env")

APIFY_TOKEN = os.getenv("APIFY_TOKEN", "")
DEFAULT_ACTOR_ID = os.getenv(
    "APIFY_ACTOR_ID", "apimaestro~linkedin-post-detail"
)
DEFAULT_FALLBACK_ACTOR_ID = os.getenv("APIFY_FALLBACK_ACTOR_ID", "")
APIFY_BASE_URL = "https://api.apify.com/v2"
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}

OUTPUT_COLUMNS = [
    "post_id",
    "post_url",
    "published_at",
    "post_type",
    "full_text",
    "repost_thoughts",
    "hashtags",
    "author_name",
    "author_profile_url",
    "author_headline",
    "author_seniority",
    "author_icp_tier",
    "reactions",
    "comments",
    "reposts",
    "engagement_score",
    "velocity_score",
    "engagement_tier",
]
JUNK_COLUMNS = [*OUTPUT_COLUMNS, "junk_reason"]
CSV_STR_DTYPES = {
    "post_id": str,
    "post_url": str,
    "published_at": str,
    "post_type": str,
    "full_text": str,
    "repost_thoughts": str,
    "hashtags": str,
    "author_name": str,
    "author_profile_url": str,
    "author_headline": str,
    "author_seniority": str,
    "author_icp_tier": str,
    "engagement_tier": str,
    "junk_reason": str,
}

ZERO_WIDTH = dict.fromkeys(map(ord, "\u200b\u200c\u200d\ufeff"), None)
URL_PATTERN = re.compile(r"https?://\S+|www\.\S+", re.IGNORECASE)
HASHTAG_PATTERN = re.compile(r"#([A-Za-z0-9_]+)")
JOB_SPAM_PATTERN = re.compile(
    r"\b(we are hiring|we're hiring|apply now|job opening|"
    r"hiring for a|dm me your resume)\b",
    re.IGNORECASE,
)
RELEVANT_CONTENT_PATTERN = re.compile(
    r"\b(strategy|ai|gtm|go-to-market|go to market)\b", re.IGNORECASE
)
DOMAIN_PATTERN = re.compile(
    r"\b(gtm|go-to-market|go to market|b2b|marketing|growth|revops|"
    r"revenue|demand gen|product marketing|sales|ai|agentic|llm|"
    r"automation|saas)\b",
    re.IGNORECASE,
)
# Order matters: VP/SVP must be checked before C-Suite/Founder so "Vice President"
# is not matched by "president".
TITLE_PATTERNS = (
    (
        "VP/SVP",
        re.compile(r"\b(svp|evp|vp|vice president)\b", re.IGNORECASE),
    ),
    (
        "C-Suite/Founder",
        re.compile(
            r"\b(ceo|cmo|cro|cto|coo|cfo|chief|founder|co-founder|"
            r"cofounder|(?<!product\s)owner|(?<!vice\s)president|managing partner)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "Director/Head",
        re.compile(
            r"\b(head of|director|principal|partner(?!\s+marketing)|"
            r"lead(?!\s+gen))\b",
            re.IGNORECASE,
        ),
    ),
)
REPOST_FLAGS = ("isRepost", "is_repost", "reposted", "repost")
NESTED_REPOST_KEYS = ("originalPost", "resharedPost", "sharedPost", "repostedPost")
URL_KEYS = ("post_url", "url", "postUrl", "link")
DATE_KEYS = (
    "date",
    "published_at",
    "publishedAt",
    "posted_at",
    "postedAt",
    "postedDate",
    "createdAt",
    "timestamp",
)


def _output_dir() -> Path:
    return PROJECT_DIR / "outputs"


def _read_csv_records(path: Path) -> list[dict]:
    if not path.exists():
        return []
    return pd.read_csv(path, dtype=CSV_STR_DTYPES).fillna("").to_dict(orient="records")


def clean_text(value: object) -> str:
    """Normalize Unicode, collapse extra newlines/spaces, and strip zero-width chars."""
    if not isinstance(value, str):
        return ""
    value = unicodedata.normalize("NFC", value.translate(ZERO_WIDTH))
    value = value.replace("\r\n", "\n").replace("\r", "\n")
    value = value.replace("\u2028", "\n").replace("\u2029", "\n")
    text = re.sub(r"\n{3,}", "\n\n", value)
    lines = [re.sub(r"[^\S\n]+", " ", line).strip() for line in text.split("\n")]
    return "\n".join(lines).strip()


def parse_published_at(value: object, now: datetime | None = None) -> str:
    """Parse timestamps, ISO strings, relative ages (e.g. '2d'), or date strings to UTC ISO-8601."""
    if value is None or value == "":
        return ""
    now = now or datetime.now(timezone.utc)

    if isinstance(value, (int, float)):
        timestamp = float(value)
        if timestamp > 10_000_000_000:
            timestamp /= 1000
        try:
            return datetime.fromtimestamp(timestamp, timezone.utc).isoformat()
        except (OverflowError, OSError, ValueError):
            return ""

    text = str(value).strip()
    if not text:
        return ""
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc).isoformat()
    except ValueError:
        pass

    relative = re.fullmatch(
        r"(?:about\s+)?(?P<count>\d+|a|an|one)\s*"
        r"(?P<unit>seconds?|secs?|s|minutes?|mins?|m|hours?|hrs?|h|"
        r"days?|d|weeks?|w|months?|mos?|mo|years?|yrs?|y)"
        r"(?:\s+ago)?",
        text.lower(),
    )
    if relative:
        count_text = relative.group("count")
        count = 1 if count_text in {"a", "an", "one"} else int(count_text)
        unit = relative.group("unit")
        if unit in {"s", "sec", "secs", "second", "seconds"}:
            delta = timedelta(seconds=count)
        elif unit in {"m", "min", "mins", "minute", "minutes"}:
            delta = timedelta(minutes=count)
        elif unit in {"h", "hr", "hrs", "hour", "hours"}:
            delta = timedelta(hours=count)
        elif unit in {"d", "day", "days"}:
            delta = timedelta(days=count)
        elif unit in {"w", "week", "weeks"}:
            delta = timedelta(weeks=count)
        elif unit in {"mo", "mos", "month", "months"}:
            month_index = now.year * 12 + now.month - 1 - count
            year, month_zero = divmod(month_index, 12)
            month = month_zero + 1
            day = min(now.day, calendar.monthrange(year, month)[1])
            return (
                now.replace(year=year, month=month, day=day)
                .astimezone(timezone.utc)
                .isoformat()
            )
        else:
            try:
                return (
                    now.replace(year=now.year - count)
                    .astimezone(timezone.utc)
                    .isoformat()
                )
            except ValueError:
                return (
                    now.replace(year=now.year - count, day=28)
                    .astimezone(timezone.utc)
                    .isoformat()
                )
        return (now - delta).astimezone(timezone.utc).isoformat()

    for date_format in (
        "%b %d, %Y",
        "%B %d, %Y",
        "%d %b %Y",
        "%d %B %Y",
        "%Y-%m-%d",
        "%Y/%m/%d",
        "%b %Y",
        "%B %Y",
    ):
        try:
            parsed = datetime.strptime(text, date_format).replace(tzinfo=timezone.utc)
            return parsed.isoformat()
        except ValueError:
            continue
    return ""


def safe_count(value: object) -> int:
    """Coerce ints, floats, formatted strings, dicts of reaction types, or lists into non-negative ints."""
    if isinstance(value, dict):
        return sum(safe_count(item) for item in value.values())
    if isinstance(value, list):
        return len(value)
    if value is None or value == "":
        return 0
    try:
        return max(0, int(float(str(value).replace(",", ""))))
    except (TypeError, ValueError, OverflowError):
        return 0


def print_console(value: object) -> None:
    encoding = getattr(sys.stdout, "encoding", None) or "utf-8"
    text = str(value).encode(encoding, errors="backslashreplace").decode(encoding)
    print(text)


def _as_text(value: object) -> str:
    if isinstance(value, dict):
        value = first_value(value, ("text", "value", "name"))
    return clean_text(value)


def classify_author(
    headline: str, author_type: str, author_profile_url: str
) -> tuple[str, str]:
    """Classify author seniority and ICP tier from headline, type, and profile URL."""
    lowered = headline.lower()
    if author_type.lower() == "company" or "/company/" in author_profile_url.lower():
        seniority = "Company"
    else:
        seniority = next(
            (label for label, pattern in TITLE_PATTERNS if pattern.search(lowered)),
            "Practitioner" if headline else "Unknown",
        )

    has_domain = bool(DOMAIN_PATTERN.search(lowered))
    if seniority in {"C-Suite/Founder", "VP/SVP", "Director/Head"} and has_domain:
        tier = "Tier_1_Leader"
    elif has_domain:
        tier = "Tier_2_Practitioner"
    else:
        tier = "Tier_3_Other"
    return seniority, tier


def _unpack_apify_item(post: dict) -> dict:
    """Flatten nested actor payloads (e.g. apimaestro) into top-level keys without altering flat records."""
    nested = post.get("post")
    if not isinstance(nested, dict):
        return post

    unpacked = {**post}
    created_at = nested.get("created_at")
    if isinstance(created_at, dict):
        created_value = first_value(
            created_at, ("date", "timestamp", "iso", "datetime")
        )
    else:
        created_value = created_at

    stats = post.get("stats") if isinstance(post.get("stats"), dict) else nested.get("stats")
    if not isinstance(stats, dict):
        stats = {}

    mappings = {
        "post_id": first_value(nested, ("id", "post_id", "urn")),
        "url": first_value(nested, ("url", "post_url", "link")),
        "text": first_value(nested, ("text", "content", "full_text")),
        "published_at": created_value,
        "isRepost": nested.get("is_repost", nested.get("isRepost", post.get("isRepost"))),
        "originalPost": first_value(
            nested, ("reshared_post", "original_post", "originalPost", "resharedPost"), None
        )
        or first_value(post, ("reshared_post", "original_post", "originalPost", "resharedPost"), None),
        "reactions": first_value(
            stats, ("total_reactions", "reactions", "likes", "like"),
            first_value(nested, ("reactions", "likes"), None),
        ),
        "comments": first_value(
            stats, ("comments", "comment_count"),
            first_value(nested, ("comments", "comment_count"), None),
        ),
        "reposts": first_value(
            stats, ("reposts", "shares", "repost_count"),
            first_value(nested, ("reposts", "shares"), None),
        ),
    }
    for key, value in mappings.items():
        if value is not None and value != "" and not unpacked.get(key):
            unpacked[key] = value
    return unpacked


def normalize_post(
    post: dict,
    serp_date: object = None,
    now: datetime | None = None,
    min_chars: int = 60,
) -> tuple[dict, str | None]:
    """Normalize a raw or stored post into the 18-column lean schema and optional junk reason."""
    post = _unpack_apify_item(post)
    url = canonical_url(first_value(post, URL_KEYS))
    raw_id = first_value(post, ("post_id", "postId", "activityId", "id"))
    post_id = extract_post_id(url, raw_id)

    nested_post = next(
        (
            post.get(key)
            for key in NESTED_REPOST_KEYS
            if isinstance(post.get(key), dict)
        ),
        {},
    )
    existing_post_type = str(post.get("post_type", ""))
    is_repost = (
        existing_post_type in {"repost_with_thoughts", "pure_repost"}
        or bool(nested_post)
        or any(
            post.get(key) is True or str(post.get(key)).lower() == "true"
            for key in REPOST_FLAGS
        )
    )
    root_text = _as_text(
        first_value(post, ("text", "postText", "post_text", "full_text", "commentary"))
    )
    shared_text = _as_text(
        first_value(nested_post, ("text", "postText", "post_text", "full_text", "content"))
    )
    if existing_post_type in {"repost_with_thoughts", "pure_repost"}:
        shared_text = _as_text(post.get("full_text")) or shared_text
    if not shared_text:
        shared_text = _as_text(
            first_value(post, ("originalPostText", "resharedPostText"))
        )

    if not is_repost:
        post_type = "original"
        full_text = root_text
        repost_thoughts = ""
    else:
        commentary = _as_text(
            first_value(
                post,
                (
                    "repost_thoughts",
                    "commentary",
                    "repostCommentary",
                    "repost_commentary",
                    "text",
                ),
            )
        )
        commentary_without_urls = clean_text(URL_PATTERN.sub("", commentary))
        if existing_post_type == "pure_repost":
            post_type = "pure_repost"
            repost_thoughts = ""
            full_text = shared_text or root_text
        elif existing_post_type == "repost_with_thoughts" or len(commentary_without_urls) >= 20:
            post_type = "repost_with_thoughts"
            repost_thoughts = commentary
            full_text = shared_text or root_text or commentary
        else:
            post_type = "pure_repost"
            repost_thoughts = ""
            full_text = shared_text or root_text

    author_data = post.get("author")
    if not isinstance(author_data, dict):
        author_data = {}
    author_value = first_value(post, ("author_name", "authorName", "author"))
    if isinstance(author_value, dict) or not author_value:
        author_value = first_value(author_data, ("name", "fullName", "title"), "Unknown")
    author_name = clean_text(author_value) or "Unknown"

    author_profile_url = canonical_url(
        first_value(
            post,
            (
                "author_profile_url",
                "authorProfileUrl",
                "authorUrl",
                "profileUrl",
                "profile_url",
            ),
            first_value(author_data, ("profileUrl", "profile_url", "url", "link")),
        )
    )
    author_headline = clean_text(
        first_value(
            post,
            ("author_headline", "authorHeadline", "headline", "occupation"),
            first_value(author_data, ("headline", "occupation", "description")),
        )
    )
    author_type = str(
        first_value(
            post,
            ("author_type", "authorType"),
            first_value(author_data, ("type", "authorType")),
        )
    )
    seniority, icp_tier = classify_author(
        author_headline, author_type, author_profile_url
    )

    date_value = first_value(post, DATE_KEYS)
    published_at = parse_published_at(date_value, now=now)
    if not published_at:
        published_at = parse_published_at(serp_date, now=now)

    reactions = safe_count(
        first_value(post, ("reactions", "reactionCount", "reactionsCount", "likes"))
    )
    comments = safe_count(
        first_value(post, ("comments", "commentCount", "commentsCount"))
    )
    reposts = safe_count(
        first_value(post, ("reposts", "repostCount", "shares", "shareCount"))
    )
    hashtags = list(
        dict.fromkeys(
            match.lower()
            for match in HASHTAG_PATTERN.findall(f"{full_text}\n{repost_thoughts}")
        )
    )

    row = {
        "post_id": post_id,
        "post_url": url,
        "published_at": published_at,
        "post_type": post_type,
        "full_text": full_text,
        "repost_thoughts": repost_thoughts,
        "hashtags": "|".join(hashtags),
        "author_name": author_name,
        "author_profile_url": author_profile_url,
        "author_headline": author_headline,
        "author_seniority": seniority,
        "author_icp_tier": icp_tier,
        "reactions": reactions,
        "comments": comments,
        "reposts": reposts,
        "engagement_score": 0.0,
        "velocity_score": 0.0,
        "engagement_tier": "Low",
    }

    junk_reason = None
    if not full_text:
        junk_reason = "empty_text"
    elif len(full_text) < min_chars and not (
        post_type == "repost_with_thoughts" and len(repost_thoughts) >= min_chars
    ):
        junk_reason = "short_text"
    elif JOB_SPAM_PATTERN.search(f"{full_text}\n{repost_thoughts}") and not (
        RELEVANT_CONTENT_PATTERN.search(f"{full_text}\n{repost_thoughts}")
    ):
        junk_reason = "job_spam"

    return row, junk_reason


def _deduplicate_posts(posts: list[dict]) -> tuple[list[dict], int]:
    """Deduplicate normalized posts by post_id; fresh scrapes override stored ones."""
    unique: dict[str, dict] = {}
    duplicates = 0
    for post in posts:
        post_id = str(post["post_id"])
        if post_id not in unique:
            unique[post_id] = post
            continue

        duplicates += 1
        current = unique[post_id]
        post_fresh = bool(post.get("_is_fresh"))
        current_fresh = bool(current.get("_is_fresh"))
        if post_fresh and not current_fresh:
            unique[post_id] = post
        elif post_fresh == current_fresh and safe_count(
            post.get("reactions")
        ) >= safe_count(current.get("reactions")):
            unique[post_id] = post

    return list(unique.values()), duplicates


def _existing_posts() -> list[dict]:
    output_dir = _output_dir()
    for json_path in (
        output_dir / "stage2_enrich_and_rank.json",
        PROJECT_DIR / "stage2_enrich_and_rank.json",
        PROJECT_DIR / "top_linkedin_posts.json",
    ):
        if json_path.exists():
            return read_json_records(json_path)

    for csv_path in (
        output_dir / "stage2_enrich_and_rank.csv",
        PROJECT_DIR / "stage2_enrich_and_rank.csv",
        PROJECT_DIR / "top_linkedin_posts.csv",
    ):
        if csv_path.exists():
            return _read_csv_records(csv_path)
    return []


def _existing_junk() -> list[dict]:
    output_dir = _output_dir()
    rows: list[dict] = []
    for path in (
        output_dir / "junk_posts.csv",
        output_dir / "junk_posts.pending.csv",
        PROJECT_DIR / "junk_posts.csv",
        PROJECT_DIR / "junk_posts.pending.csv",
    ):
        if path.exists():
            rows.extend(_read_csv_records(path))
            if path.parent == output_dir and path.name == "junk_posts.csv":
                pending = output_dir / "junk_posts.pending.csv"
                if pending.exists():
                    rows.extend(_read_csv_records(pending))
                break
    return rows


def _load_stage1_candidates() -> list[dict]:
    output_stage1 = _output_dir() / "stage1_candidates.json"
    if output_stage1.exists():
        return read_json_records(output_stage1)
    return read_json_records(PROJECT_DIR / "stage1_candidates.json")


def _fetch_actor_log_tail(
    session: requests.Session, run_id: str, max_lines: int = 15
) -> str:
    if not run_id:
        return ""
    try:
        response = session.get(
            f"{APIFY_BASE_URL}/actor-runs/{run_id}/log",
            headers={"Authorization": f"Bearer {APIFY_TOKEN}"},
            timeout=15,
        )
        if not response.ok:
            return ""
        lines = [line for line in response.text.splitlines() if line.strip()]
        tail = "\n".join(lines[-max_lines:])
        return tail.replace(APIFY_TOKEN, "[redacted]") if APIFY_TOKEN else tail
    except requests.RequestException:
        return ""


def _build_actor_payload(actor_id: str, batch: list[dict]) -> dict:
    if "apimaestro" in actor_id.lower():
        return {"post_urls": [candidate["url"] for candidate in batch]}
    return {
        "urls": [{"url": candidate["url"]} for candidate in batch],
        "maxConcurrency": 1,
        "proxyConfiguration": {"useApifyProxy": True},
    }


def _post_apify_batch(
    session: requests.Session,
    batch: list[dict],
    batch_number: int,
    actor_id: str = DEFAULT_ACTOR_ID,
    max_attempts: int = 3,
    verbose: bool = False,
) -> tuple[list[dict], str]:
    payload = _build_actor_payload(actor_id, batch)
    headers = {"Authorization": f"Bearer {APIFY_TOKEN}"}
    runs_url = f"{APIFY_BASE_URL}/acts/{actor_id}/runs"
    last_error: Exception | None = None

    for attempt in range(1, max_attempts + 1):
        try:
            run_response = session.post(
                runs_url,
                headers=headers,
                params={"waitForFinish": 300},
                json=payload,
                timeout=310,
            )
        except requests.RequestException as exc:
            last_error = exc
            if attempt < max_attempts:
                time.sleep(2 ** (attempt - 1))
                continue
            raise RuntimeError(
                f"Apify actor request failed for batch {batch_number}: {exc}"
            ) from exc

        if run_response.status_code in RETRYABLE_STATUS_CODES and attempt < max_attempts:
            time.sleep(2 ** (attempt - 1))
            continue

        if not run_response.ok:
            details = run_response.text.replace(APIFY_TOKEN, "[redacted]")
            raise RuntimeError(
                f"Apify actor request failed for batch {batch_number} "
                f"with HTTP {run_response.status_code}: {details}"
            )

        run_data = run_response.json().get("data", {})
        run_id = str(run_data.get("id", ""))
        status = str(run_data.get("status", ""))
        dataset_id = str(run_data.get("defaultDatasetId", ""))
        if not dataset_id:
            raise RuntimeError(
                f"Apify run {run_id or batch_number} returned no dataset ID (status={status})."
            )
        if verbose:
            print_console(
                f"Apify run {run_id} finished with status={status} for batch {batch_number}."
            )
            log_tail = _fetch_actor_log_tail(session, run_id)
            if log_tail:
                print_console(f"--- Apify run {run_id} log tail ---\n{log_tail}")

        items_response = session.get(
            f"{APIFY_BASE_URL}/datasets/{dataset_id}/items",
            headers=headers,
            params={"clean": "true"},
            timeout=60,
        )
        if not items_response.ok:
            details = items_response.text.replace(APIFY_TOKEN, "[redacted]")
            raise RuntimeError(
                f"Failed to fetch Apify dataset {dataset_id} for batch {batch_number}: {details}"
            )

        batch_posts = items_response.json()
        if not isinstance(batch_posts, list):
            raise RuntimeError(
                f"Apify returned an unexpected response for batch {batch_number}."
            )
        return batch_posts, run_id

    raise RuntimeError(
        f"Apify actor request failed for batch {batch_number}: {last_error}"
    )


def enrich_posts(
    candidates: list[dict],
    batch_size: int,
    min_chars: int,
    existing_posts: list[dict],
    candidates_by_url: dict[str, dict],
    existing_junk: list[dict],
    actor_id: str = DEFAULT_ACTOR_ID,
    fallback_actor_id: str = DEFAULT_FALLBACK_ACTOR_ID,
    verbose: bool = False,
) -> list[dict]:
    """Send candidate URLs to Apify in batches, checkpointing outputs after each batch."""
    posts: list[dict] = []
    error_count = 0
    total = len(candidates)

    with requests.Session() as session:
        for start in range(0, total, batch_size):
            batch = candidates[start : start + batch_size]
            batch_number = start // batch_size + 1
            active_actor = actor_id

            try:
                result = _post_apify_batch(
                    session,
                    batch,
                    batch_number,
                    actor_id=active_actor,
                    verbose=verbose,
                )
            except RuntimeError as exc:
                if not fallback_actor_id or fallback_actor_id == active_actor:
                    raise
                print_console(
                    f"Primary actor {active_actor} failed on batch {batch_number} "
                    f"({exc}); auto-switching to fallback actor {fallback_actor_id}."
                )
                active_actor = fallback_actor_id
                result = _post_apify_batch(
                    session,
                    batch,
                    batch_number,
                    actor_id=active_actor,
                    verbose=verbose,
                )

            if isinstance(result, tuple):
                batch_posts, run_id = result
            else:
                batch_posts, run_id = result, ""

            if (
                batch_posts
                and all(post.get("error") for post in batch_posts)
                and fallback_actor_id
                and fallback_actor_id != active_actor
            ):
                print_console(
                    f"Primary actor {active_actor} returned errors for batch "
                    f"{batch_number}; auto-switching to fallback actor {fallback_actor_id}."
                )
                active_actor = fallback_actor_id
                fb_result = _post_apify_batch(
                    session,
                    batch,
                    batch_number,
                    actor_id=active_actor,
                    verbose=verbose,
                )
                if isinstance(fb_result, tuple):
                    batch_posts, run_id = fb_result
                else:
                    batch_posts, run_id = fb_result, ""

            if len(batch) == 1 and len(batch_posts) == 0:
                batch_posts = [{"url": batch[0]["url"], "text": ""}]

            unpacked_posts = [_unpack_apify_item(post) for post in batch_posts]
            batch_by_id = {
                str(c.get("activity_id") or extract_post_id(c["url"])): c["url"]
                for c in batch
            }
            for post in unpacked_posts:
                if not first_value(post, URL_KEYS):
                    item_id = extract_post_id(
                        "", first_value(post, ("post_id", "postId", "activityId", "id"))
                    )
                    if item_id in batch_by_id:
                        post["url"] = batch_by_id[item_id]

            missing_url = [
                post
                for post in unpacked_posts
                if not first_value(post, URL_KEYS) and not post.get("error")
            ]
            if missing_url:
                if len(batch) != 1 or len(unpacked_posts) != 1:
                    raise RuntimeError(
                        "Apify omitted post URLs. Set --batch-size 1 so each "
                        "result can be paired unambiguously with its input URL."
                    )
                unpacked_posts[0]["url"] = batch[0]["url"]

            valid_posts: list[dict] = []
            batch_had_error = False
            for post in unpacked_posts:
                raw_url = first_value(post, URL_KEYS)
                if post.get("error"):
                    error_count += 1
                    batch_had_error = True
                    print_console(
                        f"Warning: Apify actor ({active_actor}) error for {raw_url}: {post['error']}"
                    )
                    continue
                candidate = candidates_by_url.get(canonical_url(raw_url), {})
                post["_serp_date"] = candidate.get("serp_date")
                valid_posts.append(post)

            if batch_had_error and run_id and not verbose:
                log_tail = _fetch_actor_log_tail(session, run_id)
                if log_tail:
                    print_console(f"--- Apify run {run_id} log tail ---\n{log_tail}")

            posts.extend(valid_posts)
            completed = min(start + len(batch), total)
            print(f"Enriched {completed}/{total} candidates.")
            score_and_export(
                posts,
                existing_posts=existing_posts,
                candidates_by_url=candidates_by_url,
                existing_junk=existing_junk,
                min_chars=min_chars,
                quiet=(completed < total),
            )

    if error_count:
        print(
            f"Apify returned actor-level errors for {error_count}/{total} "
            "candidates (skipped from junk_posts.csv so they can be retried)."
        )
    return posts


def _assign_engagement_tiers(dataframe: pd.DataFrame) -> None:
    scores = dataframe["engagement_score"]
    p90, p75, p40 = (scores.quantile(value) for value in (0.9, 0.75, 0.4))
    dataframe["engagement_tier"] = "Low"
    positive = scores > 0
    dataframe.loc[positive & (scores >= p40), "engagement_tier"] = "Mid"
    dataframe.loc[positive & (scores >= p75), "engagement_tier"] = "Top_25_Pct"
    dataframe.loc[positive & (scores >= p90), "engagement_tier"] = "Top_10_Pct"


def _print_summary(dataframe: pd.DataFrame, report: dict[str, int]) -> None:
    print(
        f"Exported {report['clean_posts']} clean posts and "
        f"{report['junk_posts']} junk posts; duplicate post IDs removed: "
        f"{report['duplicate_post_ids']}; duplicate junk IDs removed: "
        f"{report['duplicate_junk_ids']}; missing published_at: "
        f"{report['missing_published_at']} (two-day velocity fallback used for "
        f"{report['velocity_default_age_rows']} rows)."
    )
    print(
        "Repost distribution: "
        + json.dumps(
            dataframe["post_type"]
            .value_counts()
            .reindex(["original", "repost_with_thoughts", "pure_repost"], fill_value=0)
            .to_dict()
        )
    )
    print(
        "ICP tier distribution: "
        + json.dumps(
            dataframe["author_icp_tier"]
            .value_counts()
            .reindex(
                ["Tier_1_Leader", "Tier_2_Practitioner", "Tier_3_Other"],
                fill_value=0,
            )
            .to_dict()
        )
    )
    if not dataframe.empty:
        print_console(
            "Top 5:\n"
            + dataframe[
                [
                    "author_name",
                    "author_seniority",
                    "post_type",
                    "engagement_score",
                    "velocity_score",
                ]
            ]
            .head(5)
            .to_string(index=False)
        )


def score_and_export(
    raw_posts: list[dict],
    existing_posts: list[dict] | None = None,
    candidates_by_url: dict[str, dict] | None = None,
    existing_junk: list[dict] | None = None,
    min_chars: int = 60,
    quiet: bool = False,
) -> dict[str, int]:
    """Normalize, deduplicate, score, rank, and atomically export clean and junk datasets."""
    candidates_by_url = candidates_by_url or {}
    now = datetime.now(timezone.utc)
    normalized: list[dict] = []

    tagged_inputs = [
        *((post, False) for post in (existing_posts or [])),
        *((post, True) for post in raw_posts),
    ]
    for post, is_fresh in tagged_inputs:
        post_url = canonical_url(first_value(post, URL_KEYS))
        candidate = candidates_by_url.get(post_url, {})
        serp_date = post.get("_serp_date") or candidate.get("serp_date")
        row, junk_reason = normalize_post(
            post, serp_date=serp_date, now=now, min_chars=min_chars
        )
        row["engagement_score"] = (
            row["reactions"] + 3 * row["comments"] + 5 * row["reposts"]
        )
        if row["published_at"]:
            posted = datetime.fromisoformat(row["published_at"])
            days_old = max((now - posted).total_seconds() / 86400, 1.0)
        else:
            days_old = 2.0
        row["velocity_score"] = round(row["engagement_score"] / days_old, 2)
        row["_junk_reason"] = junk_reason
        row["_is_fresh"] = is_fresh
        normalized.append(row)

    normalized, duplicate_count = _deduplicate_posts(normalized)
    clean_rows = [
        {key: row[key] for key in OUTPUT_COLUMNS}
        for row in normalized
        if row["_junk_reason"] is None
    ]
    junk_rows = [
        {
            **{key: row[key] for key in OUTPUT_COLUMNS},
            "junk_reason": row["_junk_reason"],
            "_is_fresh": row["_is_fresh"],
        }
        for row in normalized
        if row["_junk_reason"] is not None
    ]

    clean_ids = {str(row["post_id"]) for row in clean_rows}
    old_junk = [
        {
            **{key: row.get(key, "") for key in OUTPUT_COLUMNS},
            "post_id": str(row.get("post_id", "")),
            "_junk_reason": row.get("junk_reason", "unknown"),
            "_is_fresh": False,
        }
        for row in (existing_junk or [])
        if str(row.get("post_id", "")) not in clean_ids
    ]
    new_junk = [
        {
            **{key: row[key] for key in OUTPUT_COLUMNS},
            "_junk_reason": row["junk_reason"],
            "_is_fresh": row["_is_fresh"],
        }
        for row in junk_rows
    ]
    deduped_junk, duplicate_junk = _deduplicate_posts([*old_junk, *new_junk])
    final_junk = [
        {
            **{key: row[key] for key in OUTPUT_COLUMNS},
            "junk_reason": row["_junk_reason"],
        }
        for row in deduped_junk
        if str(row["post_id"]) not in clean_ids
    ]

    dataframe = pd.DataFrame(clean_rows, columns=OUTPUT_COLUMNS)
    if not dataframe.empty:
        _assign_engagement_tiers(dataframe)
        dataframe = dataframe.sort_values(
            by=["engagement_score", "velocity_score"],
            ascending=[False, False],
        ).reset_index(drop=True)
    dataframe = dataframe.reindex(columns=OUTPUT_COLUMNS)

    output_dir = _output_dir()
    atomic_write_text(
        output_dir / "stage2_enrich_and_rank.json",
        dataframe.to_json(orient="records", indent=2, force_ascii=False),
        encoding="utf-8",
    )
    clean_csv_target = output_dir / "stage2_enrich_and_rank.csv"
    clean_csv_written = write_csv_with_fallback(
        clean_csv_target, dataframe.to_csv(index=False), encoding="utf-8"
    )
    if clean_csv_written != clean_csv_target:
        print_console(
            f"Warning: '{clean_csv_target.name}' is locked; saved CSV to "
            f"'{clean_csv_written.name}' (will auto-sync when unlocked)."
        )

    junk_csv_target = output_dir / "junk_posts.csv"
    junk_csv_written = write_csv_with_fallback(
        junk_csv_target,
        pd.DataFrame(final_junk, columns=JUNK_COLUMNS).to_csv(index=False),
        encoding="utf-8",
    )
    if junk_csv_written != junk_csv_target:
        print_console(
            f"Warning: '{junk_csv_target.name}' is locked; saved CSV to "
            f"'{junk_csv_written.name}' (will auto-sync when unlocked)."
        )

    missing_dates = int((dataframe["published_at"] == "").sum())
    report = {
        "clean_posts": len(dataframe),
        "junk_posts": len(final_junk),
        "duplicate_post_ids": duplicate_count,
        "duplicate_junk_ids": duplicate_junk,
        "empty_text_rows": int((dataframe["full_text"] == "").sum()),
        "missing_published_at": missing_dates,
        "velocity_default_age_rows": missing_dates,
    }
    if not quiet:
        _print_summary(dataframe, report)
    return report


def select_candidates(
    candidates: list[dict],
    existing_records: list[dict],
    *,
    limit: int,
    offset: int = 0,
    refresh_existing: bool = False,
) -> list[dict]:
    """Select up to `limit` candidates starting at `offset`, skipping already processed IDs/URLs."""
    existing_ids = {
        str(row.get("post_id")) for row in existing_records if row.get("post_id")
    }
    existing_urls = {
        canonical_url(first_value(row, URL_KEYS)) for row in existing_records
    }
    eligible = candidates[offset:]
    if not refresh_existing:
        eligible = [
            candidate
            for candidate in eligible
            if str(candidate.get("activity_id", "")) not in existing_ids
            and canonical_url(candidate.get("url")) not in existing_urls
        ]
    return eligible if limit == 0 else eligible[:limit]


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Enrich, classify, and rank LinkedIn posts."
    )
    parser.add_argument("--limit", type=int, default=25)
    parser.add_argument("--min-chars", type=int, default=60)
    parser.add_argument("--batch-size", type=int, default=1)
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--refresh-existing", action="store_true")
    parser.add_argument("--actor-id", default=DEFAULT_ACTOR_ID)
    parser.add_argument("--fallback-actor-id", default=DEFAULT_FALLBACK_ACTOR_ID)
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()
    if args.limit < 0:
        parser.error("--limit cannot be negative")
    if args.min_chars < 60:
        parser.error("--min-chars must be at least 60")
    if args.batch_size < 1:
        parser.error("--batch-size must be at least 1")
    if args.offset < 0:
        parser.error("--offset cannot be negative")

    print(
        f"Stage 2 config: actor={args.actor_id} | "
        f"fallback={args.fallback_actor_id or 'none'} | "
        f"limit={args.limit or 'all'} | offset={args.offset} | "
        f"batch_size={args.batch_size} | min_chars={args.min_chars} | "
        f"refresh_existing={args.refresh_existing}"
    )

    candidates = _load_stage1_candidates()
    candidates_by_url = {
        canonical_url(candidate.get("url")): candidate
        for candidate in candidates
        if canonical_url(candidate.get("url"))
    }
    existing_posts = _existing_posts()
    existing_junk = _existing_junk()
    selected = select_candidates(
        candidates,
        [*existing_posts, *existing_junk],
        limit=args.limit,
        offset=args.offset,
        refresh_existing=args.refresh_existing,
    )
    if not selected:
        score_and_export(
            [],
            existing_posts=existing_posts,
            candidates_by_url=candidates_by_url,
            existing_junk=existing_junk,
            min_chars=args.min_chars,
        )
        print("No new candidates to enrich; existing results were migrated/retained.")
        return
    if not APIFY_TOKEN or APIFY_TOKEN == "YOUR_APIFY_TOKEN":
        raise SystemExit("Set APIFY_TOKEN in the project .env file or environment.")

    print(
        f"Sending {len(selected)} new candidates to Apify; "
        f"{len(existing_posts)} clean and {len(existing_junk)} junk records "
        "are already stored."
    )
    enrich_posts(
        selected,
        batch_size=args.batch_size,
        min_chars=args.min_chars,
        existing_posts=existing_posts,
        candidates_by_url=candidates_by_url,
        existing_junk=existing_junk,
        actor_id=args.actor_id,
        fallback_actor_id=args.fallback_actor_id,
        verbose=args.verbose,
    )


if __name__ == "__main__":
    main()
