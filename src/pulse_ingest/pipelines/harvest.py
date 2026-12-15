import logging
from datetime import datetime, timezone
from pathlib import Path

from pulse_ingest.adapters.base import BaseProfileAdapter
from pulse_ingest.core.logging_utils import RunAudit
from pulse_ingest.core.snowflake import resolve_published_at
from pulse_ingest.core.urls import compute_content_hash, normalize_nfkc
from pulse_ingest.pipelines.benchmark import ADAPTER_REGISTRY
from pulse_ingest.storage.state_db import BronzeStateDB


def _select_adapter_for_entity(
    entity: dict,
    provider_mode: str,
    adapters: dict[str, BaseProfileAdapter],
) -> BaseProfileAdapter | None:
    if provider_mode != "auto":
        adapter = adapters.get(provider_mode)
        return adapter if (adapter and adapter.is_configured()) else None

    if entity.get("entity_type") == "company":
        order = ("datamagnet", "apify", "rapidapi")
    else:
        order = ("apify", "rapidapi", "datamagnet")

    for name in order:
        adapter = adapters.get(name)
        if adapter and adapter.is_configured():
            return adapter
    return None


def run_harvest(
    db: BronzeStateDB,
    *,
    provider: str = "auto",
    mode: str = "delta",
    max_pages: int = 1,
    max_posts: int = 20,
    max_credits: float = 500.0,
    cadence: str = "",
    limit_seeds: int = 0,
    bronze_dir: Path,
    audit_dir: Path,
    logger: logging.Logger,
    adapters_override: dict[str, BaseProfileAdapter] | None = None,
) -> RunAudit:
    """Harvest profile/company feeds into Bronze SQLite with watermark & credit guardrails."""
    run_id = f"harvest_{mode}_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    audit = RunAudit(run_id=run_id, stage=f"harvest:{provider}:{mode}")
    now = datetime.now(timezone.utc)

    adapters: dict[str, BaseProfileAdapter] = (
        adapters_override
        if adapters_override is not None
        else {name: cls() for name, cls in ADAPTER_REGISTRY.items()}
    )
    seeds = db.list_active_seeds(limit=limit_seeds, cadence=cadence)
    if not seeds:
        logger.warning("No active seeds matched (cadence=%r). Run `pulse bootstrap` first.", cadence)
        return audit

    effective_max_pages = 1 if mode == "delta" else max(1, max_pages)
    total_credits = 0.0
    consecutive_errors = 0
    profiles_fetched = 0
    provider_totals: dict[str, dict[str, float]] = {}

    for entity in seeds:
        if total_credits >= max_credits:
            logger.warning(
                "CIRCUIT BREAKER: Reached --max-credits %.2f; stopping harvest cleanly.",
                max_credits,
            )
            break

        adapter = _select_adapter_for_entity(entity, provider, adapters)
        if adapter is None:
            audit.record_drop(
                "no_configured_adapter",
                f"{entity['entity_id']} (provider={provider})",
                logger,
            )
            continue

        entity_id = entity["entity_id"]
        seed_source = entity.get("source", "unknown")
        cursor = ""
        seed_fetched = 0
        seed_inserted = 0
        seed_updated = 0
        newest_dt = ""
        oldest_dt = ""
        known_streak = 0
        profiles_fetched += 1
        p_stats = provider_totals.setdefault(
            adapter.provider_name,
            {"seeds": 0, "fetched": 0, "inserted": 0, "updated": 0, "credits": 0.0, "errors": 0},
        )
        p_stats["seeds"] += 1

        for page_idx in range(1, effective_max_pages + 1):
            if total_credits >= max_credits:
                break

            page = adapter.fetch_page(
                entity,
                cursor=cursor,
                max_posts=max_posts,
                bronze_dir=bronze_dir,
                run_id=run_id,
            )
            if page.error:
                consecutive_errors += 1
                p_stats["errors"] += 1
                audit.record_seed_stats(entity_id, seed_source, errors=1)
                audit.record_drop("provider_error", f"{entity_id}: {page.error}", logger)
                if consecutive_errors >= 5:
                    logger.error("CIRCUIT BREAKER: 5 consecutive provider errors; aborting run.")
                    break
                break

            consecutive_errors = 0
            total_credits += page.credits_used
            p_stats["credits"] += page.credits_used
            new_on_page = 0

            for idx, post in enumerate(page.posts):
                audit.fetched += 1
                seed_fetched += 1
                p_stats["fetched"] += 1

                # Ignore pinned posts and first 3 items of Page 1 for stop logic
                is_pinned_zone = post.is_pinned or (page_idx == 1 and idx < 3)
                already_known = db.has_post(post.post_id)
                if already_known and not is_pinned_zone:
                    known_streak += 1
                elif not already_known:
                    known_streak = 0
                    new_on_page += 1

                published_at, drift_note = resolve_published_at(
                    post.post_id, post.api_published_at, now=now
                )
                if drift_note:
                    audit.record_anomaly("timestamp_drift", post.post_id, drift_note, logger)
                if published_at:
                    newest_dt = max(newest_dt, published_at)
                    oldest_dt = min(oldest_dt, published_at) if oldest_dt else published_at

                clean_body = normalize_nfkc(post.full_text)
                content_hash = compute_content_hash(entity_id, clean_body)
                outcome = db.upsert_raw_post(
                    {
                        "post_id": post.post_id,
                        "content_hash": content_hash,
                        "entity_id": entity_id,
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
                    p_stats["inserted"] += 1
                else:
                    audit.updated += 1
                    seed_updated += 1
                    p_stats["updated"] += 1

                if mode == "delta" and known_streak >= 3:
                    logger.debug("STOP [known_streak>=3]: %s", entity_id)
                    break

            if new_on_page == 0 and page_idx > 1:
                logger.debug("STOP [zero_new_ids]: %s page=%d", entity_id, page_idx)
                break
            if not page.next_cursor or (mode == "delta" and known_streak >= 3):
                break
            cursor = page.next_cursor

        db.update_seed_watermark(
            entity_id,
            newest_post_at=newest_dt,
            oldest_post_at=oldest_dt,
            had_new_posts=(seed_inserted > 0),
        )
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
            adapter.provider_name,
            entity_id,
            seed_source,
            seed_fetched,
            seed_inserted,
            seed_updated,
        )
        if consecutive_errors >= 5:
            break

    for pname, ps in provider_totals.items():
        logger.info(
            "PROVIDER SUMMARY [%s]: seeds=%d fetched=%d inserted=%d updated=%d errors=%d credits=%.2f",
            pname,
            ps["seeds"],
            ps["fetched"],
            ps["inserted"],
            ps["updated"],
            ps["errors"],
            ps["credits"],
        )

    db.record_fetch_run(
        {
            "run_id": run_id,
            "provider": provider,
            "mode": mode,
            "started_at": audit.started_at,
            "credits_used": total_credits,
            "profiles_fetched": profiles_fetched,
            "new_posts": audit.inserted,
            "updated_posts": audit.updated,
            "errors_count": sum(audit.dropped.values()),
            "audit_summary": audit.to_dict(),
        }
    )
    audit.write_report(audit_dir)
    audit.log_summary(logger)
    return audit
