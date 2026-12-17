import json
import logging
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from pulse_ingest.core.exporter import (
    JUNK_COLUMNS,
    OUTPUT_COLUMNS,
    atomic_write_text,
    export_silver_datasets,
)
from pulse_ingest.core.hygiene import DOMAIN_PATTERN, evaluate_junk_reason, extract_hashtags
from pulse_ingest.core.icp_scorer import (
    assign_engagement_tiers,
    classify_author,
    compute_scores,
)
from pulse_ingest.core.logging_utils import RunAudit, log_stage_artifacts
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
    filter_non_english: bool = True,
    filter_domain: bool = False,
    include_provenance: bool = False,
) -> dict[str, object]:
    """Transform Bronze SQLite posts into the frozen 18-column Silver CSV, JSON, Parquet + attribution report."""
    run_id = f"silver_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    audit = RunAudit(run_id=run_id, stage="export_silver")
    now = datetime.now(timezone.utc)
    logger.info(
        "Hygiene config: filter_non_english=%s (pass --no-filter-non-english to keep non-English posts) | "
        "filter_domain=%s (non-destructive domain telemetry enabled)",
        filter_non_english,
        filter_domain,
    )

    raw_rows = db.fetch_posts_for_silver()
    logger.info("Loaded %d Bronze rows from SQLite for Silver export.", len(raw_rows))

    clean_records: list[dict] = []
    junk_records: list[dict] = []
    seen_pure_repost_hashes: set[str] = set()
    domain_relevant_count = 0
    off_domain_count = 0
    vendor_stats: dict[str, dict[str, int | str]] = defaultdict(
        lambda: {"branch": "unknown", "clean": 0, "junk": 0, "total": 0}
    )

    for raw in raw_rows:
        audit.fetched += 1
        post_type = raw.get("post_type") or "original"
        full_text = normalize_nfkc(raw.get("full_text", ""))
        repost_thoughts = normalize_nfkc(raw.get("repost_thoughts", ""))
        vendor = raw.get("source_vendor") or "legacy_or_benchmark"
        v_branch = raw.get("provider_branch") or "sustainable"

        if dedupe_pure_reposts and post_type == "pure_repost":
            body_key = f"{raw.get('original_post_id') or ''}::{full_text[:150].lower()}"
            if body_key in seen_pure_repost_hashes:
                audit.record_skip("duplicate_pure_repost", raw["post_id"], logger)
                continue
            seen_pure_repost_hashes.add(body_key)

        author_name = (
            normalize_nfkc(raw.get("author_name") or raw.get("seed_display_name") or "Unknown")
            or "Unknown"
        )
        author_profile_url = raw.get("author_profile_url") or raw.get("seed_profile_url") or ""
        author_headline = normalize_nfkc(
            raw.get("author_headline") or raw.get("seed_headline") or ""
        )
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
        if include_provenance:
            row["source_vendor"] = vendor
            row["provider_branch"] = v_branch

        vendor_stats[vendor]["branch"] = v_branch
        vendor_stats[vendor]["total"] = int(vendor_stats[vendor]["total"]) + 1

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
            vendor_stats[vendor]["junk"] = int(vendor_stats[vendor]["junk"]) + 1
        else:
            audit.inserted += 1
            clean_records.append(row)
            vendor_stats[vendor]["clean"] = int(vendor_stats[vendor]["clean"]) + 1
            if DOMAIN_PATTERN.search(f"{full_text}\n{repost_thoughts}"):
                domain_relevant_count += 1
            else:
                off_domain_count += 1

    cols = [*OUTPUT_COLUMNS, "source_vendor", "provider_branch"] if include_provenance else OUTPUT_COLUMNS
    clean_df = pd.DataFrame(clean_records, columns=cols)
    if not clean_df.empty:
        assign_engagement_tiers(clean_df)
        clean_df = clean_df.sort_values(
            by=["engagement_score", "velocity_score"],
            ascending=[False, False],
        ).reset_index(drop=True)

    junk_cols = [*cols, "junk_reason"] if include_provenance else JUNK_COLUMNS
    junk_df = pd.DataFrame(junk_records, columns=junk_cols)
    paths = export_silver_datasets(clean_df, junk_df, out_dir, logger)

    attribution_report = {
        "generated_at": now.isoformat(),
        "filter_non_english": filter_non_english,
        "filter_domain": filter_domain,
        "total_clean_posts": len(clean_df),
        "domain_relevant_posts": domain_relevant_count,
        "off_domain_posts": off_domain_count,
        "total_junk_posts": len(junk_df),
        "by_vendor": {
            v: {
                **stats,
                "clean_yield_pct": round(100 * int(stats["clean"]) / int(stats["total"]), 1)
                if int(stats["total"])
                else 0.0,
            }
            for v, stats in vendor_stats.items()
        },
        "vendor_usage_ledger": db.get_all_vendor_usage(),
    }
    attr_path = out_dir / "provider_attribution_report.json"
    atomic_write_text(attr_path, json.dumps(attribution_report, indent=2), encoding="utf-8")
    paths["attribution_report"] = str(attr_path)

    audit_path = audit_dir / f"{audit.run_id}.json"
    audit.write_report(audit_dir)
    audit.log_summary(logger)
    total_db_posts = db.get_status_summary()["raw_posts_total"]
    logger.info(
        "SILVER EXPORT TOTALS: clean_csv_rows=%d (domain_relevant=%d, off_domain=%d) junk_csv_rows=%d skipped_pure_reposts=%d total_posts_in_db=%d",
        len(clean_df),
        domain_relevant_count,
        off_domain_count,
        len(junk_df),
        audit.skipped["duplicate_pure_repost"],
        total_db_posts,
    )
    log_stage_artifacts(
        logger,
        stage="export_silver",
        audit_path=audit_path,
        db_path=db.db_path,
        total_posts_in_db=total_db_posts,
        outputs=paths,
    )
    return {
        "clean_posts": len(clean_df),
        "domain_relevant_posts": domain_relevant_count,
        "off_domain_posts": off_domain_count,
        "junk_posts": len(junk_df),
        "skipped_pure_reposts": audit.skipped["duplicate_pure_repost"],
        "icp_tiers": (
            clean_df["author_icp_tier"].value_counts().to_dict() if not clean_df.empty else {}
        ),
        "paths": paths,
    }
