import logging
from datetime import datetime, timezone
from pathlib import Path

from rich.progress import BarColumn, Progress, SpinnerColumn, TextColumn, TimeElapsedColumn

from pulse_ingest.adapters.base import BaseProfileAdapter
from pulse_ingest.adapters.brightdata import BrightDataPostsAdapter, QuotaExhaustedError
from pulse_ingest.core.logging_utils import RunAudit
from pulse_ingest.core.router import ProviderRouter
from pulse_ingest.core.snowflake import resolve_published_at
from pulse_ingest.core.urls import compute_content_hash, normalize_nfkc
from pulse_ingest.pipelines.benchmark import ADAPTER_REGISTRY
from pulse_ingest.storage.state_db import BronzeStateDB


def _select_adapter_for_entity(
    entity: dict,
    provider_mode: str,
    adapters: dict[str, BaseProfileAdapter],
    branch: str = "sustainable",
) -> BaseProfileAdapter | None:
    if provider_mode != "auto":
        adapter = adapters.get(provider_mode)
        return adapter if (adapter and adapter.is_configured()) else None

    if entity.get("entity_type") == "company":
        order = ("datamagnet", "apify", "rapidapi") if branch == "all" else ("apify", "rapidapi")
    else:
        order = ("brightdata_posts", "apify", "rapidapi", "datamagnet") if branch == "all" else ("brightdata_posts", "apify")

    for name in order:
        adapter = adapters.get(name)
        if adapter and adapter.is_configured():
            return adapter
    return None


def _commit_post(
    db: BronzeStateDB,
    post,
    *,
    entity_id: str,
    vendor_name: str,
    branch: str,
    raw_json_path: str,
    now: datetime,
    audit: RunAudit,
    logger: logging.Logger,
) -> str:
    published_at, drift_note = resolve_published_at(
        post.post_id, post.api_published_at, now=now
    )
    if drift_note:
        audit.record_anomaly("timestamp_drift", post.post_id, drift_note, logger)

    clean_body = normalize_nfkc(post.full_text)
    content_hash = compute_content_hash(entity_id, clean_body)
    return db.upsert_raw_post(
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
            "raw_json_path": raw_json_path,
            "source_vendor": vendor_name,
            "provider_branch": branch,
            "first_seen_vendor": vendor_name,
            "last_updated_vendor": vendor_name,
        }
    )


def run_harvest(
    db: BronzeStateDB,
    *,
    provider: str = "auto",
    branch: str = "sustainable",
    mode: str = "backfill",
    max_pages: int = 10,
    max_posts: int = 100,
    max_credits: float = 4900.0,
    batch_size: int = 25,
    cadence: str = "",
    entity_type: str = "",
    only_unscraped: bool = False,
    limit_seeds: int = 0,
    error_limit: int = 5,
    start_date: str | None = None,
    end_date: str | None = None,
    snowball: bool = True,
    snowball_min_refs: int = 2,
    checkpoint_silver_dir: Path | None = None,
    config_path: Path | None = None,
    bronze_dir: Path,
    audit_dir: Path,
    logger: logging.Logger,
    adapters_override: dict[str, BaseProfileAdapter] | None = None,
) -> RunAudit:
    """High-volume, multi-branch harvester with failover, watermark stops, and $0 snowballing."""
    run_id = f"harvest_{mode}_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    audit = RunAudit(run_id=run_id, stage=f"harvest:{provider}:{mode}")
    now = datetime.now(timezone.utc)

    adapters: dict[str, BaseProfileAdapter] = (
        adapters_override
        if adapters_override is not None
        else {
            **{name: cls() for name, cls in ADAPTER_REGISTRY.items()},
            "brightdata_posts": BrightDataPostsAdapter(),
        }
    )

    if config_path and config_path.exists() and provider == "auto" and adapters_override is None:
        router = ProviderRouter(config_path)
        eligible = router.get_eligible_harvesters(db, branch_filter=branch)
        if eligible:
            logger.info(
                "Router active (%s): order=%s",
                branch,
                [cfg.name for cfg, _ in eligible],
            )

    seeds = db.list_active_seeds(
        limit=limit_seeds,
        cadence=cadence,
        entity_type=entity_type,
        only_unscraped=only_unscraped,
    )
    if not seeds:
        logger.warning("No active seeds matched (cadence=%r). Run `pulse bootstrap` first.", cadence)
        return audit

    effective_max_pages = 1 if mode == "delta" else max(1, max_pages)
    total_credits = 0.0
    consecutive_errors = 0
    profiles_fetched = 0
    provider_totals: dict[str, dict[str, float]] = {}

    # Fast batch path when BrightDataPostsAdapter is selected in auto/explicit mode
    bd_adapter = adapters.get("brightdata_posts")
    use_bd_batch = (
        bd_adapter is not None
        and bd_adapter.is_configured()
        and branch in {"sustainable", "all"}
        and provider in {"auto", "brightdata_posts"}
        and isinstance(bd_adapter, BrightDataPostsAdapter)
        and adapters_override is None
    )

    remaining_seeds = list(seeds)
    if use_bd_batch and bd_adapter is not None:
        bd_eligible = [s for s in remaining_seeds if s.get("entity_type") != "company"]
        company_overflow = [s for s in remaining_seeds if s.get("entity_type") == "company"]
        p_stats = provider_totals.setdefault(
            bd_adapter.provider_name,
            {"seeds": 0, "fetched": 0, "inserted": 0, "updated": 0, "credits": 0.0, "errors": 0},
        )
        total_batches = (len(bd_eligible) + max(1, batch_size) - 1) // max(1, batch_size)
        with Progress(
            SpinnerColumn(),
            TextColumn("[progress.description]{task.description}"),
            BarColumn(),
            TextColumn("{task.completed}/{task.total} batches"),
            TimeElapsedColumn(),
            transient=True,
        ) as progress:
            bd_task = progress.add_task("BrightData harvest", total=total_batches)
            for start in range(0, len(bd_eligible), max(1, batch_size)):
                if total_credits >= max_credits:
                    logger.warning("CIRCUIT BREAKER: Reached --max-credits %.2f.", max_credits)
                    bd_eligible = []
                    break
                batch = bd_eligible[start : start + max(1, batch_size)]
                try:
                    batch_res = bd_adapter.fetch_batch(
                        batch,
                        start_date=start_date,
                        end_date=end_date,
                        bronze_dir=bronze_dir,
                        run_id=run_id,
                    )
                except QuotaExhaustedError as exc:
                    logger.warning("FAILOVER: %s; routing remaining seeds to secondary providers.", exc)
                    remaining_seeds = bd_eligible[start:] + company_overflow
                    break
                except Exception as exc:
                    consecutive_errors += 1
                    p_stats["errors"] += 1
                    audit.record_drop("provider_error", f"brightdata_batch: {exc}", logger)
                    if consecutive_errors >= 3:
                        logger.warning("FAILOVER: Bright Data batch errors; routing remaining seeds to secondary.")
                        remaining_seeds = bd_eligible[start:] + company_overflow
                        break
                    progress.advance(bd_task)
                    continue

                consecutive_errors = 0
                total_credits += batch_res.credits_used
                p_stats["credits"] += batch_res.credits_used
                p_stats["seeds"] += len(batch)
                profiles_fetched += len(batch)
                db.record_vendor_usage(
                    bd_adapter.provider_name,
                    bd_adapter.branch,
                    credits_used=batch_res.credits_used,
                    records_fetched=len(batch_res.posts),
                    failed_calls=len(batch_res.failed_entities),
                )

                for fail in batch_res.failed_entities:
                    p_stats["errors"] += 1
                    audit.record_drop("provider_error", f"{fail['entity_id']}: {fail['error']}", logger)

                for post in batch_res.posts:
                    audit.fetched += 1
                    p_stats["fetched"] += 1
                    outcome = _commit_post(
                        db,
                        post,
                        entity_id=post.entity_id,
                        vendor_name=bd_adapter.provider_name,
                        branch=bd_adapter.branch,
                        raw_json_path=batch_res.raw_json_path,
                        now=now,
                        audit=audit,
                        logger=logger,
                    )
                    if outcome == "inserted":
                        audit.inserted += 1
                        p_stats["inserted"] += 1
                    else:
                        audit.updated += 1
                        p_stats["updated"] += 1

                for b_entity in batch:
                    db.update_seed_watermark(
                        b_entity["entity_id"],
                        had_new_posts=(len(batch_res.posts) > 0),
                    )

                progress.advance(bd_task)
                logger.info(
                    "PROGRESS [brightdata_posts]: batch %d/%d | fetched=%d inserted=%d updated=%d | elapsed=%.1fs",
                    (start // max(1, batch_size)) + 1,
                    total_batches,
                    audit.fetched,
                    audit.inserted,
                    audit.updated,
                    audit.duration_seconds,
                )
                if checkpoint_silver_dir is not None:
                    import csv as _csv
                    import pandas as _pd
                    from pulse_ingest.core.exporter import atomic_write_text
                    checkpoint_silver_dir.mkdir(parents=True, exist_ok=True)
                    snap_rows = db.fetch_posts_for_silver()
                    atomic_write_text(
                        checkpoint_silver_dir / "stage2_enrich_and_rank.pending.csv",
                        _pd.DataFrame(snap_rows).to_csv(index=False, quoting=_csv.QUOTE_ALL),
                    )
            else:
                remaining_seeds = company_overflow if provider == "auto" else []

    for entity in remaining_seeds:
        if total_credits >= max_credits:
            logger.warning("CIRCUIT BREAKER: Reached --max-credits %.2f; stopping.", max_credits)
            break

        adapter = _select_adapter_for_entity(entity, provider, adapters, branch=branch)
        if adapter is None:
            audit.record_drop("no_configured_adapter", f"{entity['entity_id']} (provider={provider})", logger)
            continue

        entity_id = entity["entity_id"]
        seed_source = entity.get("source", "unknown")
        adapter_branch = getattr(adapter, "branch", "sustainable" if adapter.provider_name in {"apify", "brightdata_posts"} else "burst")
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
                db.record_vendor_usage(adapter.provider_name, adapter_branch, failed_calls=1)
                if consecutive_errors >= error_limit:
                    logger.error(
                        "CIRCUIT BREAKER: %d consecutive provider errors; aborting run.",
                        error_limit,
                    )
                    break
                break

            consecutive_errors = 0
            total_credits += page.credits_used
            p_stats["credits"] += page.credits_used
            db.record_vendor_usage(
                adapter.provider_name,
                adapter_branch,
                credits_used=page.credits_used,
                records_fetched=len(page.posts),
            )
            new_on_page = 0

            for idx, post in enumerate(page.posts):
                audit.fetched += 1
                seed_fetched += 1
                p_stats["fetched"] += 1

                is_pinned_zone = post.is_pinned or (page_idx == 1 and idx < 3)
                already_known = db.has_post(post.post_id)
                if already_known and not is_pinned_zone:
                    known_streak += 1
                elif not already_known:
                    known_streak = 0
                    new_on_page += 1

                outcome = _commit_post(
                    db,
                    post,
                    entity_id=entity_id,
                    vendor_name=adapter.provider_name,
                    branch=adapter_branch,
                    raw_json_path=page.raw_json_path,
                    now=now,
                    audit=audit,
                    logger=logger,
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
        if consecutive_errors >= error_limit:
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

    if snowball:
        sb = db.snowball_seeds_from_posts(min_refs=snowball_min_refs)
        logger.info(
            "SNOWBALL ($0): candidates_found=%d promoted_new_seeds=%d (min_refs=%d)",
            sb["candidates_found"],
            sb["promoted_seeds"],
            snowball_min_refs,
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
