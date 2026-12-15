import logging
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from pulse_ingest.core.exporter import (
    JUNK_COLUMNS,
    OUTPUT_COLUMNS,
    export_silver_datasets,
)
from pulse_ingest.core.hygiene import evaluate_junk_reason, extract_hashtags
from pulse_ingest.core.icp_scorer import (
    assign_engagement_tiers,
    classify_author,
    compute_scores,
)
from pulse_ingest.core.logging_utils import RunAudit
from pulse_ingest.core.urls import normalize_nfkc
from pulse_ingest.storage.state_db import BronzeStateDB


def run_export_silver(
    db: BronzeStateDB,
    out_dir: Path,
    audit_dir: Path,
    logger: logging.Logger,
    *,
    min_chars: int = 60,
    dedupe_pure_reposts: bool = True,
    filter_non_english: bool = False,
    filter_domain: bool = False,
) -> dict[str, object]:
    """Transform Bronze SQLite posts into the frozen 18-column Silver CSV, JSON, and Parquet."""
    run_id = f"silver_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    audit = RunAudit(run_id=run_id, stage="export_silver")
    now = datetime.now(timezone.utc)

    raw_rows = db.fetch_posts_for_silver()
    logger.info("Loaded %d Bronze rows from SQLite for Silver export.", len(raw_rows))

    clean_records: list[dict] = []
    junk_records: list[dict] = []
    seen_pure_repost_hashes: set[str] = set()

    for raw in raw_rows:
        audit.fetched += 1
        post_type = raw.get("post_type") or "original"
        full_text = normalize_nfkc(raw.get("full_text", ""))
        repost_thoughts = normalize_nfkc(raw.get("repost_thoughts", ""))

        if dedupe_pure_reposts and post_type == "pure_repost":
            body_key = f"{raw.get('original_post_id') or ''}::{full_text[:150].lower()}"
            if body_key in seen_pure_repost_hashes:
                audit.record_skip("duplicate_pure_repost", raw["post_id"], logger)
                continue
            seen_pure_repost_hashes.add(body_key)

        author_name = normalize_nfkc(raw.get("author_name") or raw.get("seed_display_name") or "Unknown") or "Unknown"
        author_profile_url = raw.get("author_profile_url") or raw.get("seed_profile_url") or ""
        author_headline = normalize_nfkc(raw.get("author_headline") or raw.get("seed_headline") or "")
        author_type = "company" if raw.get("seed_entity_type") == "company" else "person"

        seniority, icp_tier = classify_author(author_headline, author_type, author_profile_url)
        reactions = int(raw.get("reactions") or 0)
        comments = int(raw.get("comments") or 0)
        reposts = int(raw.get("reposts") or 0)
        published_at = raw.get("published_at") or ""
        engagement_score, velocity_score = compute_scores(
            reactions, comments, reposts, published_at, now
        )

        row = {
            "post_id": str(raw["post_id"]),
            "post_url": raw.get("post_url", ""),
            "published_at": published_at,
            "post_type": post_type,
            "full_text": full_text,
            "repost_thoughts": repost_thoughts,
            "hashtags": extract_hashtags(full_text, repost_thoughts),
            "author_name": author_name,
            "author_profile_url": author_profile_url,
            "author_headline": author_headline,
            "author_seniority": seniority,
            "author_icp_tier": icp_tier,
            "reactions": reactions,
            "comments": comments,
            "reposts": reposts,
            "engagement_score": engagement_score,
            "velocity_score": velocity_score,
            "engagement_tier": "Low",
        }

        junk_reason = evaluate_junk_reason(
            full_text,
            repost_thoughts,
            post_type,
            min_chars=min_chars,
            filter_non_english=filter_non_english,
            filter_domain=filter_domain,
        )
        if junk_reason:
            audit.record_drop(junk_reason, f"post_id={row['post_id']}", logger)
            junk_records.append({**row, "junk_reason": junk_reason})
        else:
            audit.inserted += 1
            clean_records.append(row)

    clean_df = pd.DataFrame(clean_records, columns=OUTPUT_COLUMNS)
    if not clean_df.empty:
        assign_engagement_tiers(clean_df)
        clean_df = clean_df.sort_values(
            by=["engagement_score", "velocity_score"],
            ascending=[False, False],
        ).reset_index(drop=True)

    junk_df = pd.DataFrame(junk_records, columns=JUNK_COLUMNS)
    paths = export_silver_datasets(clean_df, junk_df, out_dir, logger)

    audit.write_report(audit_dir)
    audit.log_summary(logger)
    return {
        "clean_posts": len(clean_df),
        "junk_posts": len(junk_df),
        "skipped_pure_reposts": audit.skipped["duplicate_pure_repost"],
        "icp_tiers": (
            clean_df["author_icp_tier"].value_counts().to_dict() if not clean_df.empty else {}
        ),
        "paths": paths,
    }
