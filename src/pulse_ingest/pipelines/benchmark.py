import logging
from datetime import datetime, timezone
from pathlib import Path

from pulse_ingest.adapters.apify_profile import ApifyProfileAdapter
from pulse_ingest.adapters.base import BaseProfileAdapter
from pulse_ingest.adapters.datamagnet import DatamagnetAdapter
from pulse_ingest.adapters.rapidapi_fresh import RapidAPIFreshAdapter
from pulse_ingest.core.logging_utils import RunAudit
from pulse_ingest.core.snowflake import resolve_published_at
from pulse_ingest.core.urls import compute_content_hash, normalize_nfkc
from pulse_ingest.storage.state_db import BronzeStateDB

ADAPTER_REGISTRY: dict[str, type[BaseProfileAdapter]] = {
    "datamagnet": DatamagnetAdapter,
    "rapidapi": RapidAPIFreshAdapter,
    "apify": ApifyProfileAdapter,
}


def run_benchmark(
    db: BronzeStateDB,
    provider_names: list[str],
    sample_size: int,
    max_posts: int,
    bronze_dir: Path,
    audit_dir: Path,
    logger: logging.Logger,
    adapters_override: dict[str, BaseProfileAdapter] | None = None,
) -> list[dict]:
    """Run a $0 free-tier shootout across providers and audit freshness, truncation, and schema fit."""
    seeds = db.list_active_seeds(limit=sample_size)
    if not seeds:
        logger.warning("No active seeds in SQLite. Run `pulse bootstrap` first.")
        return []

    run_id = f"benchmark_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    results: list[dict] = []
    now = datetime.now(timezone.utc)

    for name in provider_names:
        adapter = (
            adapters_override[name]
            if adapters_override and name in adapters_override
            else ADAPTER_REGISTRY[name]()
        )
        if not adapter.is_configured():
            logger.warning(
                "Provider '%s' is not configured (missing API key in .env); skipping.",
                name,
            )
            results.append(
                {
                    "provider": name,
                    "status": "SKIPPED_NO_KEY",
                    "posts": 0,
                    "credits": 0.0,
                }
            )
            continue

        audit = RunAudit(run_id=f"{run_id}_{name}", stage=f"benchmark:{name}")
        total_credits = 0.0
        truncated_count = 0
        empty_repost_count = 0
        missing_headline_count = 0
        newest_dt: datetime | None = None
        errors_count = 0

        for entity in seeds:
            entity_id = entity["entity_id"]
            seed_source = entity.get("source", "unknown")
            page = adapter.fetch_page(
                entity, max_posts=max_posts, bronze_dir=bronze_dir, run_id=audit.run_id
            )
            if page.error:
                errors_count += 1
                audit.record_seed_stats(entity_id, seed_source, errors=1)
                audit.record_drop("provider_error", f"{entity_id}: {page.error}", logger)
                continue

            total_credits += page.credits_used
            seed_fetched = 0
            seed_inserted = 0
            seed_updated = 0
            for post in page.posts:
                audit.fetched += 1
                seed_fetched += 1
                if post.is_truncated:
                    truncated_count += 1
                    audit.record_anomaly("truncated_text", post.post_id, "Ends with '...'", logger)
                if post.post_type != "original" and not post.full_text:
                    empty_repost_count += 1
                    audit.record_anomaly("empty_repost", post.post_id, "Repost missing original body", logger)
                if not post.author_headline:
                    missing_headline_count += 1

                published_at, drift_note = resolve_published_at(
                    post.post_id, post.api_published_at, now=now
                )
                if drift_note:
                    audit.record_anomaly("timestamp_drift", post.post_id, drift_note, logger)
                if published_at:
                    dt = datetime.fromisoformat(published_at)
                    if newest_dt is None or dt > newest_dt:
                        newest_dt = dt

                clean_body = normalize_nfkc(post.full_text)
                content_hash = compute_content_hash(entity["entity_id"], clean_body)
                outcome = db.upsert_raw_post(
                    {
                        "post_id": post.post_id,
                        "content_hash": content_hash,
                        "entity_id": entity["entity_id"],
                        "platform": post.platform,
                        "post_url": post.post_url,
                        "published_at": published_at,
                        "scraped_at": now.isoformat(),
                        "post_type": post.post_type,
                        "original_post_id": post.original_post_id,
                        "original_author_url": post.original_author_url,
                        "author_name": post.author_name,
                        "author_profile_url": post.author_profile_url,
                        "author_headline": post.author_headline,
                        "full_text": clean_body,
                        "repost_thoughts": normalize_nfkc(post.repost_thoughts),
                        "reactions": post.reactions,
                        "comments": post.comments,
                        "reposts": post.reposts,
                        "raw_json_path": page.raw_json_path,
                    }
                )
                if outcome == "inserted":
                    audit.inserted += 1
                    seed_inserted += 1
                else:
                    audit.updated += 1
                    seed_updated += 1

            audit.record_seed_stats(
                entity_id,
                seed_source,
                fetched=seed_fetched,
                inserted=seed_inserted,
                updated=seed_updated,
            )
            logger.info(
                "SEED CONTRIBUTION [provider=%s | entity=%s | source=%s]: "
                "fetched=%d inserted=%d updated=%d",
                name,
                entity_id,
                seed_source,
                seed_fetched,
                seed_inserted,
                seed_updated,
            )

        logger.info(
            "PROVIDER SUMMARY [%s]: seeds=%d fetched=%d inserted=%d updated=%d "
            "errors=%d credits=%.2f",
            name,
            len(seeds),
            audit.fetched,
            audit.inserted,
            audit.updated,
            errors_count,
            total_credits,
        )

        freshness_lag_days = (
            round((now - newest_dt).total_seconds() / 86400, 2) if newest_dt else None
        )
        truncation_pct = round(100 * truncated_count / audit.fetched, 1) if audit.fetched else 0.0
        gate_pass = (
            audit.fetched > 0
            and (freshness_lag_days is not None and freshness_lag_days <= 7.0)
            and truncation_pct <= 5.0
        )

        db.record_fetch_run(
            {
                "run_id": audit.run_id,
                "provider": name,
                "mode": "benchmark",
                "started_at": audit.started_at,
                "credits_used": total_credits,
                "profiles_fetched": len(seeds),
                "new_posts": audit.inserted,
                "updated_posts": audit.updated,
                "errors_count": errors_count,
                "audit_summary": audit.to_dict(),
            }
        )
        audit.write_report(audit_dir)
        audit.log_summary(logger)

        results.append(
            {
                "provider": name,
                "status": "PASS" if gate_pass else "FAIL_GATE",
                "posts": audit.fetched,
                "credits": round(total_credits, 2),
                "posts_per_credit": round(audit.fetched / total_credits, 2) if total_credits else 0.0,
                "freshness_lag_days": freshness_lag_days,
                "truncation_pct": truncation_pct,
                "empty_reposts": empty_repost_count,
                "missing_headlines": missing_headline_count,
                "errors": errors_count,
            }
        )

    return results
