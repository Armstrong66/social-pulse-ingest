import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from rich.progress import BarColumn, Progress, SpinnerColumn, TextColumn, TimeElapsedColumn

from pulse_ingest.adapters.base import BaseProfileAdapter, is_auth_or_config_error, is_quota_error
from pulse_ingest.adapters.brightdata import (
    BrightDataPostsAdapter,
    QuotaExhaustedError,
    SnapshotTimeoutError,
)
from pulse_ingest.core.logging_utils import RunAudit, log_stage_artifacts
from pulse_ingest.core.router import ProviderRouter
from pulse_ingest.core.snowflake import resolve_published_at
from pulse_ingest.core.urls import compute_content_hash, normalize_nfkc
from pulse_ingest.pipelines.benchmark import ADAPTER_REGISTRY
from pulse_ingest.storage.state_db import BronzeStateDB


def _classify_provider_error(error_msg: str) -> str:
    if is_auth_or_config_error(error_msg):
        return "auth_or_config_error"
    if is_quota_error(error_msg):
        return "quota_exhausted"
    low = error_msg.lower()
    if "dead page" in low or ("404" in low and "rapidapi.com" not in low):
        return "dead_404"
    if "404" in low and "rapidapi.com" in low:
        return "auth_or_config_error"
    if "minimal layout" in low:
        return "minimal_layout"
    if "signup blocking" in low or "login" in low:
        return "signup_wall"
    if "timed out" in low or "timeout" in low:
        return "timeout"
    return "other"


def _record_pending_snapshot(
    bronze_dir: Path,
    *,
    snapshot_id: str,
    run_id: str,
    entity_ids: list[str],
) -> Path:
    pending_path = bronze_dir / "pending_snapshots.json"
    pending_path.parent.mkdir(parents=True, exist_ok=True)
    items: list[dict] = []
    if pending_path.exists():
        try:
            loaded = json.loads(pending_path.read_text(encoding="utf-8"))
            if isinstance(loaded, list):
                items = loaded
        except Exception:
            items = []
    if not any(it.get("snapshot_id") == snapshot_id for it in items):
        items.append(
            {
                "snapshot_id": snapshot_id,
                "run_id": run_id,
                "entity_ids": entity_ids,
                "recorded_at": datetime.now(timezone.utc).isoformat(),
            }
        )
    pending_path.write_text(json.dumps(items, indent=2), encoding="utf-8")
    return pending_path


def _select_adapter_for_entity(
    entity: dict,
    provider_mode: str,
    adapters: dict[str, BaseProfileAdapter],
    branch: str = "sustainable",
    exhausted_providers: set[str] | None = None,
) -> BaseProfileAdapter | None:
    exhausted = exhausted_providers or set()
    if provider_mode != "auto":
        if provider_mode in exhausted:
            return None
        adapter = adapters.get(provider_mode)
        return adapter if (adapter and adapter.is_configured()) else None

    if entity.get("entity_type") == "company":
        order = ("datamagnet", "apify", "rapidapi") if branch == "all" else ("apify", "rapidapi")
    else:
        order = ("brightdata_posts", "apify", "rapidapi", "datamagnet") if branch == "all" else ("brightdata_posts", "apify")

    for name in order:
        if name in exhausted:
            continue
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

    unscraped_count = sum(1 for s in seeds if not s.get("last_scraped_at"))
    already_scraped_count = len(seeds) - unscraped_count
    logger.info(
        "Seed pool matched: total_active=%d | unscraped=%d (prioritized first) | already_scraped=%d",
        len(seeds),
        unscraped_count,
        already_scraped_count,
    )

    effective_max_pages = 1 if mode == "delta" else max(1, max_pages)
    total_credits = 0.0
    consecutive_errors = 0
    profiles_fetched = 0
    deactivated_404 = 0
    error_breakdown: dict[str, int] = {}
    provider_totals: dict[str, dict[str, float]] = {}
    exhausted_providers: set[str] = set()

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
    try:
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
                except SnapshotTimeoutError as exc:
                    consecutive_errors += 1
                    p_stats["errors"] += 1
                    bucket = _classify_provider_error(str(exc))
                    error_breakdown[bucket] = error_breakdown.get(bucket, 0) + 1
                    pending_file = _record_pending_snapshot(
                        bronze_dir,
                        snapshot_id=exc.snapshot_id,
                        run_id=run_id,
                        entity_ids=[e["entity_id"] for e in batch],
                    )
                    audit.record_drop("provider_error", f"brightdata_batch: {exc}", logger)
                    logger.warning(
                        "Saved timed-out snapshot %s to %s (run `pulse recover-snapshots` later).",
                        exc.snapshot_id,
                        pending_file,
                    )
                    if consecutive_errors >= 3:
                        logger.warning("FAILOVER: Bright Data batch timeouts; routing remaining seeds to secondary.")
                        remaining_seeds = bd_eligible[start:] + company_overflow
                        break
                    progress.advance(bd_task)
                    continue
                except Exception as exc:
                    consecutive_errors += 1
                    p_stats["errors"] += 1
                    bucket = _classify_provider_error(str(exc))
                    error_breakdown[bucket] = error_breakdown.get(bucket, 0) + 1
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

                dead_candidates: set[str] = set()
                for fail in batch_res.failed_entities:
                    p_stats["errors"] += 1
                    bucket = _classify_provider_error(str(fail.get("error", "")))
                    error_breakdown[bucket] = error_breakdown.get(bucket, 0) + 1
                    audit.record_drop("provider_error", f"{fail['entity_id']}: {fail['error']}", logger)
                    eid = str(fail.get("entity_id", ""))
                    if bucket == "dead_404" and eid.startswith(("in:", "company:")):
                        dead_candidates.add(eid)

                per_seed_batch: dict[str, dict[str, int]] = {
                    b["entity_id"]: {"fetched": 0, "inserted": 0, "updated": 0}
                    for b in batch
                }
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
                    ps_entry = per_seed_batch.setdefault(
                        post.entity_id, {"fetched": 0, "inserted": 0, "updated": 0}
                    )
                    ps_entry["fetched"] += 1
                    if outcome == "inserted":
                        audit.inserted += 1
                        p_stats["inserted"] += 1
                        ps_entry["inserted"] += 1
                    else:
                        audit.updated += 1
                        p_stats["updated"] += 1
                        ps_entry["updated"] += 1

                dead_in_batch: set[str] = set()
                for eid in dead_candidates:
                    if per_seed_batch.get(eid, {}).get("fetched", 0) == 0:
                        if db.deactivate_seed(eid, reason="dead_404"):
                            dead_in_batch.add(eid)
                            deactivated_404 += 1

                for b_entity in batch:
                    eid = b_entity["entity_id"]
                    ps_entry = per_seed_batch.get(eid, {"fetched": 0, "inserted": 0, "updated": 0})
                    audit.record_seed_stats(
                        eid,
                        b_entity.get("source", "unknown"),
                        fetched=ps_entry["fetched"],
                        inserted=ps_entry["inserted"],
                        updated=ps_entry["updated"],
                    )
                    if eid not in dead_in_batch:
                        db.update_seed_watermark(
                            eid,
                            had_new_posts=(ps_entry["fetched"] > 0),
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

      if remaining_seeds:
        with Progress(
            SpinnerColumn(),
            TextColumn("[progress.description]{task.description}"),
            BarColumn(),
            TextColumn("{task.completed}/{task.total} seeds"),
            TimeElapsedColumn(),
            transient=True,
        ) as seed_progress:
            seed_task = seed_progress.add_task(
                f"Harvest ({provider})", total=len(remaining_seeds)
            )
            for seed_idx, entity in enumerate(remaining_seeds, start=1):
                if total_credits >= max_credits:
                    logger.warning("CIRCUIT BREAKER: Reached --max-credits %.2f; stopping.", max_credits)
                    break

                adapter = _select_adapter_for_entity(
                    entity, provider, adapters, branch=branch, exhausted_providers=exhausted_providers
                )
                if adapter is None:
                    audit.record_drop(
                        "no_configured_adapter",
                        f"{entity['entity_id']} (provider={provider}, exhausted={sorted(exhausted_providers)})",
                        logger,
                    )
                    seed_progress.advance(seed_task)
                    if provider != "auto" and provider in exhausted_providers:
                        logger.warning("Stopping run cleanly: selected provider '%s' exhausted its quota.", provider)
                        break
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
                        p_stats["errors"] += 1
                        bucket = _classify_provider_error(page.error)
                        error_breakdown[bucket] = error_breakdown.get(bucket, 0) + 1
                        audit.record_seed_stats(entity_id, seed_source, errors=1)
                        audit.record_drop("provider_error", f"{entity_id}: {page.error}", logger)
                        db.record_vendor_usage(adapter.provider_name, adapter_branch, failed_calls=1)
                        if bucket in {"quota_exhausted", "auth_or_config_error"}:
                            exhausted_providers.add(adapter.provider_name)
                            if bucket == "auth_or_config_error":
                                logger.error(
                                    "API CONFIG / AUTH ERROR [%s]: Verify .env key, header, or endpoint — %s",
                                    adapter.provider_name,
                                    page.error,
                                )
                            else:
                                logger.warning(
                                    "QUOTA EXHAUSTED [%s]: %s; failing over / stopping cleanly.",
                                    adapter.provider_name,
                                    page.error,
                                )
                            break
                        consecutive_errors += 1
                        if (
                            bucket == "dead_404"
                            and seed_fetched == 0
                            and entity_id.startswith(("in:", "company:"))
                        ):
                            if db.deactivate_seed(entity_id, reason="dead_404"):
                                deactivated_404 += 1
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
                    "fetched=%d inserted=%d updated=%d | progress=%d/%d elapsed=%.1fs",
                    adapter.provider_name,
                    entity_id,
                    seed_source,
                    seed_fetched,
                    seed_inserted,
                    seed_updated,
                    seed_idx,
                    len(remaining_seeds),
                    audit.duration_seconds,
                )
                seed_progress.advance(seed_task)
                if consecutive_errors >= error_limit:
                    break

    except KeyboardInterrupt:
        logger.warning("INTERRUPTED (Ctrl+C): Saving partial Bronze state, run ledger, and audit report.")
    finally:
        for pname, ps in provider_totals.items():
            logger.info(
                "PROVIDER SUMMARY [%s]: seeds=%d fetched=%d inserted=%d updated=%d errors=%d credits=%.2f deactivated_404=%d error_breakdown=%s",
                pname,
                ps["seeds"],
                ps["fetched"],
                ps["inserted"],
                ps["updated"],
                ps["errors"],
                ps["credits"],
                deactivated_404,
                error_breakdown,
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
        audit_path = audit.write_report(audit_dir)
        audit.log_summary(logger)
        total_db_posts = db.get_status_summary()["raw_posts_total"]
        stage_outputs: dict[str, str | Path] = {"raw_bronze_dir": bronze_dir / "raw_responses"}
        if checkpoint_silver_dir is not None:
            stage_outputs["pending_csv"] = checkpoint_silver_dir / "stage2_enrich_and_rank.pending.csv"
        log_stage_artifacts(
            logger,
            stage=audit.stage,
            audit_path=audit_path,
            db_path=db.db_path,
            total_posts_in_db=total_db_posts,
            outputs=stage_outputs,
        )
    return audit


def recover_pending_snapshots(
    db: BronzeStateDB,
    bronze_dir: Path,
    audit_dir: Path,
    logger: logging.Logger,
    *,
    snapshot_ids: list[str] | None = None,
    adapter_override: BrightDataPostsAdapter | None = None,
) -> RunAudit:
    """Poll and ingest any timed-out Bright Data snapshots recorded in pending_snapshots.json."""
    run_id = f"recover_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    audit = RunAudit(run_id=run_id, stage="recover:brightdata_posts")
    now = datetime.now(timezone.utc)
    adapter = adapter_override or BrightDataPostsAdapter()
    if not adapter.is_configured():
        logger.warning("Bright Data API key is not configured; cannot recover snapshots.")
        return audit

    pending_path = bronze_dir / "pending_snapshots.json"
    pending: list[dict] = []
    if pending_path.exists():
        try:
            loaded = json.loads(pending_path.read_text(encoding="utf-8"))
            if isinstance(loaded, list):
                pending = loaded
        except Exception:
            pending = []

    if snapshot_ids:
        existing_ids = {p.get("snapshot_id") for p in pending}
        for sid in snapshot_ids:
            if sid not in existing_ids:
                pending.append({"snapshot_id": sid, "run_id": run_id, "entity_ids": []})

    if not pending:
        logger.info("No pending Bright Data snapshots to recover.")
        return audit

    still_pending: list[dict] = []
    for entry in pending:
        sid = str(entry.get("snapshot_id", "")).strip()
        if not sid:
            continue
        try:
            res = adapter.fetch_snapshot(sid, bronze_dir=bronze_dir, run_id=run_id)
        except Exception as exc:
            audit.record_drop("provider_error", f"snapshot:{sid}: {exc}", logger)
            still_pending.append(entry)
            continue

        per_seed_rec: dict[str, dict[str, int]] = {}
        for post in res.posts:
            audit.fetched += 1
            outcome = _commit_post(
                db,
                post,
                entity_id=post.entity_id,
                vendor_name=adapter.provider_name,
                branch=adapter.branch,
                raw_json_path=res.raw_json_path,
                now=now,
                audit=audit,
                logger=logger,
            )
            ps_entry = per_seed_rec.setdefault(
                post.entity_id, {"fetched": 0, "inserted": 0, "updated": 0}
            )
            ps_entry["fetched"] += 1
            if outcome == "inserted":
                audit.inserted += 1
                ps_entry["inserted"] += 1
            else:
                audit.updated += 1
                ps_entry["updated"] += 1

        for eid, ps_entry in per_seed_rec.items():
            audit.record_seed_stats(
                eid,
                "recovered_snapshot",
                fetched=ps_entry["fetched"],
                inserted=ps_entry["inserted"],
                updated=ps_entry["updated"],
            )
            db.update_seed_watermark(eid, had_new_posts=(ps_entry["fetched"] > 0))

        for fail in res.failed_entities:
            bucket = _classify_provider_error(str(fail.get("error", "")))
            audit.record_drop("provider_error", f"{fail['entity_id']}: {fail['error']}", logger)
            eid = str(fail.get("entity_id", ""))
            if (
                bucket == "dead_404"
                and eid.startswith(("in:", "company:"))
                and per_seed_rec.get(eid, {}).get("fetched", 0) == 0
            ):
                db.deactivate_seed(eid, reason="dead_404")

    if pending_path.exists() or still_pending:
        pending_path.parent.mkdir(parents=True, exist_ok=True)
        pending_path.write_text(json.dumps(still_pending, indent=2), encoding="utf-8")

    audit_path = audit.write_report(audit_dir)
    audit.log_summary(logger)
    log_stage_artifacts(
        logger,
        stage=audit.stage,
        audit_path=audit_path,
        db_path=db.db_path,
        total_posts_in_db=db.get_status_summary()["raw_posts_total"],
        outputs={"pending_snapshots": pending_path},
    )
    return audit
