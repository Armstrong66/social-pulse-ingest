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
    export_silver_datasets_polars,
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


def _merge_existing_silver(
    out_dir: Path,
    clean_records: list[dict],
    junk_records: list[dict],
    cols: list[str],
    junk_cols: list[str],
    logger: logging.Logger,
) -> tuple[list[dict], list[dict], int]:
    """Merge newly exported DB rows into any existing Silver/junk files without overwriting historical rows."""
    clean_by_id: dict[str, dict] = {}
    preserved_clean = 0
    existing_parquet = out_dir / "stage2_enrich_and_rank.parquet"
    existing_csv = out_dir / "stage2_enrich_and_rank.csv"
    if existing_parquet.exists():
        ext_df = pd.read_parquet(existing_parquet)
        ext_df["post_id"] = ext_df["post_id"].astype(str)
        for rec in ext_df.to_dict(orient="records"):
            pid = str(rec.get("post_id") or "")
            if pid:
                clean_by_id[pid] = {c: rec.get(c, "") for c in cols}
    elif existing_csv.exists():
        ext_df = pd.read_csv(existing_csv, dtype={"post_id": str})
        for rec in ext_df.to_dict(orient="records"):
            pid = str(rec.get("post_id") or "")
            if pid:
                clean_by_id[pid] = {c: rec.get(c, "") for c in cols}

    new_clean_ids = {str(r["post_id"]) for r in clean_records}
    new_junk_ids = {str(r["post_id"]) for r in junk_records}
    for pid, rec in list(clean_by_id.items()):
        if pid in new_junk_ids:
            clean_by_id.pop(pid, None)
        elif pid not in new_clean_ids:
            preserved_clean += 1
    for rec in clean_records:
        clean_by_id[str(rec["post_id"])] = rec

    junk_by_id: dict[str, dict] = {}
    existing_junk_csv = out_dir / "junk_posts.csv"
    if existing_junk_csv.exists():
        j_df = pd.read_csv(existing_junk_csv, dtype={"post_id": str})
        for rec in j_df.to_dict(orient="records"):
            pid = str(rec.get("post_id") or "")
            if pid and pid not in clean_by_id:
                junk_by_id[pid] = {c: rec.get(c, "") for c in junk_cols}
    for rec in junk_records:
        pid = str(rec["post_id"])
        if pid not in clean_by_id:
            junk_by_id[pid] = rec

    if preserved_clean > 0:
        from pulse_ingest.core.icp_scorer import compute_scores

        now_ts = datetime.now(timezone.utc)
        for rec in clean_by_id.values():
            if str(rec.get("post_id")) not in new_clean_ids:
                eng, vel = compute_scores(
                    int(rec.get("reactions") or 0),
                    int(rec.get("comments") or 0),
                    int(rec.get("reposts") or 0),
                    str(rec.get("published_at") or ""),
                    now_ts,
                )
                rec["engagement_score"] = eng
                rec["velocity_score"] = vel
        logger.info(
            "Silver non-destructive merge: db_clean=%d + preserved_existing=%d -> merged_unique=%d (velocity recomputed)",
            len(clean_records),
            preserved_clean,
            len(clean_by_id),
        )
    return list(clean_by_id.values()), list(junk_by_id.values()), preserved_clean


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
    overwrite: bool = False,
    engine: str = "auto",
    polars_threshold: int = 100_000,
    chunk_size: int = 10_000,
) -> dict[str, object]:
    """Transform Bronze SQLite posts into the frozen 18-column Silver CSV, JSON, Parquet + attribution report."""
    run_id = f"silver_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    audit = RunAudit(run_id=run_id, stage="export_silver")
    now = datetime.now(timezone.utc)
    total_db_posts = db.get_status_summary()["raw_posts_total"]
    logger.info(
        "Hygiene config: filter_non_english=%s (pass --no-filter-non-english to keep non-English posts) | "
        "filter_domain=%s (non-destructive domain telemetry enabled) | engine=%s (polars_threshold=%d)",
        filter_non_english,
        filter_domain,
        engine,
        polars_threshold,
    )
    logger.info("Streaming %d Bronze rows from SQLite in chunks of %d.", total_db_posts, chunk_size)

    clean_records: list[dict] = []
    junk_records: list[dict] = []
    seen_pure_repost_hashes: set[str] = set()
    domain_relevant_count = 0
    off_domain_count = 0
    vendor_stats: dict[str, dict[str, int | str]] = defaultdict(
        lambda: {"branch": "unknown", "clean": 0, "junk": 0, "total": 0}
    )

    for raw in (row for chunk in db.iter_posts_for_silver(chunk_size=chunk_size) for row in chunk):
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
            reactions=reactions,
            comments=comments,
            reposts=reposts,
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
    junk_cols = [*cols, "junk_reason"] if include_provenance else JUNK_COLUMNS
    preserved_existing = 0
    if not overwrite:
        clean_records, junk_records, preserved_existing = _merge_existing_silver(
            out_dir, clean_records, junk_records, cols, junk_cols, logger
        )

    use_polars = engine == "polars" or (engine == "auto" and total_db_posts >= polars_threshold)
    active_engine = "pandas"
    if use_polars:
        try:
            import polars as _pl  # noqa: F401
            active_engine = "polars"
        except ImportError:
            logger.info(
                "Polars requested/threshold met (%d >= %d), but `polars` is not installed (install `pip install '.[scale]'`); using Pandas.",
                total_db_posts,
                polars_threshold,
            )

    logger.info("Export engine selected: %s (rows=%d, threshold=%d)", active_engine, total_db_posts, polars_threshold)
    if active_engine == "polars":
        paths = export_silver_datasets_polars(
            clean_records, junk_records, out_dir, logger, clean_cols=cols, junk_cols=junk_cols
        )
        icp_tiers: dict[str, int] = {}
        for r in clean_records:
            t = str(r.get("author_icp_tier") or "Tier_3_Other")
            icp_tiers[t] = icp_tiers.get(t, 0) + 1
    else:
        clean_df = pd.DataFrame(clean_records, columns=cols)
        if not clean_df.empty:
            assign_engagement_tiers(clean_df)
            clean_df = clean_df.sort_values(
                by=["engagement_score", "velocity_score"],
                ascending=[False, False],
            ).reset_index(drop=True)
        junk_df = pd.DataFrame(junk_records, columns=junk_cols)
        paths = export_silver_datasets(clean_df, junk_df, out_dir, logger)
        icp_tiers = clean_df["author_icp_tier"].value_counts().to_dict() if not clean_df.empty else {}

    clean_count = len(clean_records)
    junk_count = len(junk_records)
    attribution_report = {
        "generated_at": now.isoformat(),
        "export_engine": active_engine,
        "filter_non_english": filter_non_english,
        "filter_domain": filter_domain,
        "total_clean_posts": clean_count,
        "domain_relevant_posts": domain_relevant_count,
        "off_domain_posts": off_domain_count,
        "total_junk_posts": junk_count,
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
        "SILVER EXPORT TOTALS [%s]: clean_csv_rows=%d (domain_relevant=%d, off_domain=%d) junk_csv_rows=%d skipped_pure_reposts=%d total_posts_in_db=%d",
        active_engine,
        clean_count,
        domain_relevant_count,
        off_domain_count,
        junk_count,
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
        "export_engine": active_engine,
        "clean_posts": clean_count,
        "domain_relevant_posts": domain_relevant_count,
        "off_domain_posts": off_domain_count,
        "junk_posts": junk_count,
        "skipped_pure_reposts": audit.skipped["duplicate_pure_repost"],
        "icp_tiers": icp_tiers,
        "paths": paths,
    }
