import logging
import re
from datetime import datetime, timezone
from pathlib import Path

from rich.progress import BarColumn, Progress, SpinnerColumn, TextColumn, TimeElapsedColumn

from pulse_ingest.adapters.base import is_auth_or_config_error, is_quota_error
from pulse_ingest.adapters.crustdata import DEFAULT_CRUSTDATA_KEYWORDS, CrustdataPostAdapter
from pulse_ingest.adapters.linkedin_scraper_api import LinkedInScraperApiAdapter
from pulse_ingest.core.logging_utils import RunAudit, log_stage_artifacts
from pulse_ingest.pipelines.harvest import _commit_post
from pulse_ingest.storage.state_db import BronzeStateDB


def run_crustdata_burst(
    db: BronzeStateDB,
    *,
    keywords: tuple[str, ...] = DEFAULT_CRUSTDATA_KEYWORDS,
    limit: int = 20,
    pages: int = 1,
    bronze_dir: Path,
    audit_dir: Path,
    logger: logging.Logger,
    adapter_override: CrustdataPostAdapter | None = None,
) -> RunAudit:
    """Isolated one-time Crustdata Social Post burst runner; never alters sustainable core."""
    run_id = f"burst_crustdata_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    audit = RunAudit(run_id=run_id, stage="burst:crustdata")
    now = datetime.now(timezone.utc)
    adapter = adapter_override or CrustdataPostAdapter()
    if not adapter.is_configured():
        logger.warning("CRUSTDATA_API_KEY is not configured; skipping Crustdata burst.")
        return audit

    total_calls = 0
    total_credits = 0.0
    planned = len(keywords) * max(1, pages)
    row = db.conn.execute(
        "SELECT MAX(published_at) FROM raw_posts WHERE source_vendor = 'crustdata' AND published_at != ''"
    ).fetchone()
    since_date = str(row[0]) if (row and row[0]) else ""
    if since_date:
        logger.info("Crustdata incremental watermark: date_posted > %s (skipping older seen posts)", since_date)
    try:
        with Progress(
            SpinnerColumn(),
            TextColumn("[progress.description]{task.description}"),
            BarColumn(),
            TextColumn("{task.completed}/{task.total} queries"),
            TimeElapsedColumn(),
            transient=True,
        ) as progress:
            task = progress.add_task("Crustdata burst", total=max(1, planned))
            stop_now = False
            for kw in keywords:
                if stop_now:
                    break
                for page in range(1, max(1, pages) + 1):
                    try:
                        kwargs = {
                            "limit": limit,
                            "page": page,
                            "bronze_dir": bronze_dir,
                            "run_id": run_id,
                        }
                        if since_date:
                            kwargs["since_date"] = since_date
                        posts, raw_path = adapter.fetch_keyword_posts(kw, **kwargs)
                    except Exception as exc:
                        err_msg = str(exc)
                        audit.record_drop("provider_error", f"crustdata:{kw}: {err_msg}", logger)
                        db.record_vendor_usage(adapter.provider_name, adapter.branch, failed_calls=1)
                        progress.advance(task)
                        if is_auth_or_config_error(err_msg):
                            logger.error(
                                "API CONFIG / AUTH ERROR [crustdata]: Verify CRUSTDATA_API_KEY or request payload — %s",
                                err_msg,
                            )
                            stop_now = True
                        elif is_quota_error(err_msg):
                            logger.warning("QUOTA EXHAUSTED [crustdata]: %s; stopping cleanly.", err_msg)
                            stop_now = True
                        break

                    total_calls += 1
                    total_credits += float(len(posts) or 1)
                    db.record_vendor_usage(
                        adapter.provider_name,
                        adapter.branch,
                        credits_used=float(len(posts) or 1),
                        records_fetched=len(posts),
                    )
                    for post in posts:
                        audit.fetched += 1
                        outcome = _commit_post(
                            db,
                            post,
                            entity_id=post.entity_id,
                            vendor_name=adapter.provider_name,
                            branch=adapter.branch,
                            raw_json_path=raw_path,
                            now=now,
                            audit=audit,
                            logger=logger,
                        )
                        if outcome == "inserted":
                            audit.inserted += 1
                        else:
                            audit.updated += 1
                    progress.advance(task)
                    logger.info(
                        "CRUSTDATA PROGRESS: kw=%r page=%d | fetched=%d inserted=%d updated=%d | elapsed=%.1fs",
                        kw,
                        page,
                        audit.fetched,
                        audit.inserted,
                        audit.updated,
                        audit.duration_seconds,
                    )
                    if not posts:
                        break
    except KeyboardInterrupt:
        logger.warning("INTERRUPTED (Ctrl+C): Saving partial Crustdata burst state.")
    finally:
        db.record_fetch_run(
            {
                "run_id": run_id,
                "provider": adapter.provider_name,
                "mode": "burst",
                "started_at": audit.started_at,
                "credits_used": total_credits,
                "profiles_fetched": total_calls,
                "new_posts": audit.inserted,
                "updated_posts": audit.updated,
                "errors_count": sum(audit.dropped.values()),
                "audit_summary": audit.to_dict(),
            }
        )
        audit_path = audit.write_report(audit_dir)
        audit.log_summary(logger)
        log_stage_artifacts(
            logger,
            stage=audit.stage,
            audit_path=audit_path,
            db_path=db.db_path,
            total_posts_in_db=db.get_status_summary()["raw_posts_total"],
            outputs={"raw_bronze_dir": bronze_dir / "raw_responses" / adapter.provider_name},
        )
    return audit


def run_linkedin_post_enrich_burst(
    db: BronzeStateDB,
    *,
    limit: int = 100,
    bronze_dir: Path,
    audit_dir: Path,
    logger: logging.Logger,
    adapter_override: LinkedInScraperApiAdapter | None = None,
) -> RunAudit:
    """Enrich dormant V1 /posts/ URLs via linkedinscraperapi.com one-time burst credits."""
    run_id = f"burst_enrich_posts_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    audit = RunAudit(run_id=run_id, stage="burst:linkedin_scraper_api")
    now = datetime.now(timezone.utc)
    adapter = adapter_override or LinkedInScraperApiAdapter()
    if not adapter.is_configured():
        logger.warning("LINKEDIN_SCRAPER_API_KEY is not configured; skipping post-URL enrichment.")
        return audit

    rows = db.conn.execute(
        """
        SELECT se.entity_id, se.profile_url
        FROM seed_entities se
        LEFT JOIN raw_posts rp ON rp.post_url = se.profile_url
        WHERE se.status = 'invalid_post_url'
          AND se.profile_url LIKE '%/posts/%'
          AND rp.post_id IS NULL
        ORDER BY se.created_at ASC
        LIMIT ?
        """,
        (max(1, int(limit)),),
    ).fetchall()
    targets = [dict(r) for r in rows]
    if not targets:
        logger.info("No unenriched /posts/ URLs found in seed_entities.")
        return audit

    logger.info("Found %d dormant /posts/ URLs to enrich via linkedinscraperapi.com.", len(targets))
    processed = 0
    total_credits = 0.0
    try:
        with Progress(
            SpinnerColumn(),
            TextColumn("[progress.description]{task.description}"),
            BarColumn(),
            TextColumn("{task.completed}/{task.total} posts"),
            TimeElapsedColumn(),
            transient=True,
        ) as progress:
            task = progress.add_task("Enrich /posts/ burst", total=len(targets))
            for idx, item in enumerate(targets, start=1):
                url = re.sub(r"^https?://linkedin\.com/https?/+", "https://", item["profile_url"])
                try:
                    post, raw_path = adapter.fetch_post(url, bronze_dir=bronze_dir, run_id=run_id)
                except Exception as exc:
                    err_msg = str(exc)
                    audit.record_drop("provider_error", f"{url}: {err_msg}", logger)
                    db.record_vendor_usage(adapter.provider_name, adapter.branch, failed_calls=1)
                    if "http 404" in err_msg.lower() or "item_not_found" in err_msg.lower():
                        db.conn.execute(
                            "UPDATE seed_entities SET status = 'dead_404' WHERE entity_id = ?",
                            (item["entity_id"],),
                        )
                        db.conn.commit()
                    progress.advance(task)
                    if is_auth_or_config_error(err_msg):
                        logger.error(
                            "API CONFIG / AUTH ERROR [linkedin_scraper_api]: Verify LINKEDIN_SCRAPER_API_KEY or endpoint — %s",
                            err_msg,
                        )
                        break
                    if is_quota_error(err_msg):
                        logger.warning("QUOTA EXHAUSTED [linkedin_scraper_api]: %s; stopping cleanly.", err_msg)
                        break
                    continue

                processed += 1
                total_credits += 1.0
                db.record_vendor_usage(
                    adapter.provider_name,
                    adapter.branch,
                    credits_used=1.0,
                    records_fetched=1 if post else 0,
                )
                db.conn.execute(
                    "UPDATE seed_entities SET status = 'enriched_post_url' WHERE entity_id = ?",
                    (item["entity_id"],),
                )
                db.conn.commit()
                if post is not None:
                    audit.fetched += 1
                    outcome = _commit_post(
                        db,
                        post,
                        entity_id=post.entity_id,
                        vendor_name=adapter.provider_name,
                        branch=adapter.branch,
                        raw_json_path=raw_path,
                        now=now,
                        audit=audit,
                        logger=logger,
                    )
                    if outcome == "inserted":
                        audit.inserted += 1
                    else:
                        audit.updated += 1
                progress.advance(task)
                if idx % 10 == 0 or idx == len(targets):
                    logger.info(
                        "ENRICH PROGRESS [linkedin_scraper_api]: %d/%d | fetched=%d inserted=%d updated=%d | elapsed=%.1fs",
                        idx,
                        len(targets),
                        audit.fetched,
                        audit.inserted,
                        audit.updated,
                        audit.duration_seconds,
                    )
    except KeyboardInterrupt:
        logger.warning("INTERRUPTED (Ctrl+C): Saving partial LinkedInScraperAPI burst state.")
    finally:
        db.record_fetch_run(
            {
                "run_id": run_id,
                "provider": adapter.provider_name,
                "mode": "burst",
                "started_at": audit.started_at,
                "credits_used": total_credits,
                "profiles_fetched": processed,
                "new_posts": audit.inserted,
                "updated_posts": audit.updated,
                "errors_count": sum(audit.dropped.values()),
                "audit_summary": audit.to_dict(),
            }
        )
        audit_path = audit.write_report(audit_dir)
        audit.log_summary(logger)
        log_stage_artifacts(
            logger,
            stage=audit.stage,
            audit_path=audit_path,
            db_path=db.db_path,
            total_posts_in_db=db.get_status_summary()["raw_posts_total"],
            outputs={"raw_bronze_dir": bronze_dir / "raw_responses" / adapter.provider_name},
        )
    return audit
