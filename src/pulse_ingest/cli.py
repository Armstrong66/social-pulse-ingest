import json
import logging
import time
from pathlib import Path

import typer
from dotenv import load_dotenv
from rich.progress import BarColumn, Progress, SpinnerColumn, TextColumn, TimeElapsedColumn

from pulse_ingest.adapters.crustdata import DEFAULT_CRUSTDATA_KEYWORDS
from pulse_ingest.adapters.serpapi_xray import SerpApiXrayAdapter, SerperXrayAdapter
from pulse_ingest.core.logging_utils import log_stage_artifacts, setup_logging
from pulse_ingest.pipelines.benchmark import ADAPTER_REGISTRY, run_benchmark
from pulse_ingest.pipelines.bootstrap import run_bootstrap
from pulse_ingest.pipelines.burst import run_crustdata_burst, run_linkedin_post_enrich_burst
from pulse_ingest.pipelines.export_silver import run_export_silver
from pulse_ingest.pipelines.harvest import recover_pending_snapshots, run_harvest
from pulse_ingest.storage.state_db import BronzeStateDB

app = typer.Typer(
    name="pulse",
    help="Entity-first social media data ingestion & Bronze-to-Silver pipeline.",
    no_args_is_help=True,
    pretty_exceptions_show_locals=False,
)


def _default_paths() -> tuple[Path, Path, Path]:
    root = Path.cwd()
    bronze_dir = root / "outputs" / "bronze"
    db_path = bronze_dir / "v2_state.sqlite"
    audit_dir = bronze_dir / "run_audits"
    return bronze_dir, db_path, audit_dir


def _cli_logger(bronze_dir: Path, verbose: bool) -> "logging.Logger":
    return setup_logging(
        verbose=verbose,
        log_file=bronze_dir / "pulse.log",
        latest_log_file=bronze_dir.parent / "logs" / "latest_run.log",
    )


@app.callback()
def main_callback() -> None:
    load_dotenv(Path.cwd() / ".env")


@app.command()
def bootstrap(
    from_v1: Path = typer.Option(
        Path("outputs/stage2_enrich_and_rank.json"),
        "--from-v1",
        help="Path to V1 CSV or JSON output to extract verified author profiles.",
    ),
    lists: Path = typer.Option(
        Path("configs/seed_sources.yaml"),
        "--lists",
        help="Path to curated seed entities YAML file.",
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable DEBUG logging."),
) -> None:
    """Populate `seed_entities` in SQLite Bronze state from V1 outputs and YAML lists."""
    bronze_dir, db_path, audit_dir = _default_paths()
    logger = _cli_logger(bronze_dir, verbose)
    logger.info("Bootstrap config: from_v1=%s | lists=%s | db=%s", from_v1, lists, db_path)
    with BronzeStateDB(db_path) as db:
        run_bootstrap(db, from_v1, lists, audit_dir, logger)
        log_stage_artifacts(
            logger,
            stage="bootstrap",
            db_path=db_path,
            total_posts_in_db=db.get_status_summary()["raw_posts_total"],
            outputs={"seed_sources": lists},
        )


@app.command()
def benchmark(
    sample: int = typer.Option(5, "--sample", help="Number of active seeds to benchmark."),
    max_posts: int = typer.Option(20, "--max-posts", help="Max posts per seed."),
    providers: str = typer.Option(
        "datamagnet,rapidapi,apify",
        "--providers",
        help="Comma-separated providers to test.",
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable DEBUG logging."),
) -> None:
    """Run a $0 free-tier shootout across providers and audit freshness & truncation."""
    bronze_dir, db_path, audit_dir = _default_paths()
    logger = _cli_logger(bronze_dir, verbose)
    requested = [p.strip().lower() for p in providers.split(",") if p.strip()]
    unknown = [p for p in requested if p not in ADAPTER_REGISTRY]
    if unknown:
        raise typer.BadParameter(f"Unknown providers: {unknown}. Valid: {list(ADAPTER_REGISTRY)}")

    logger.info(
        "Benchmark config: providers=%s | sample=%d | max_posts=%d",
        requested,
        sample,
        max_posts,
    )
    with BronzeStateDB(db_path) as db:
        summary = run_benchmark(
            db, requested, sample, max_posts, bronze_dir, audit_dir, logger
        )
        log_stage_artifacts(
            logger,
            stage="benchmark",
            db_path=db_path,
            total_posts_in_db=db.get_status_summary()["raw_posts_total"],
            outputs={"audits_dir": audit_dir},
        )
    typer.echo(json.dumps(summary, indent=2))


@app.command("discover-seeds")
def discover_seeds(
    pages: int = typer.Option(2, "--pages", help="Google pages per X-Ray query."),
    provider: str = typer.Option(
        "auto",
        "--provider",
        help="X-Ray provider: auto (prefers Serper.dev burst if configured), serper, or serpapi.",
    ),
    query: list[str] = typer.Option(
        [],
        "--query",
        "-q",
        help="Optional custom X-Ray query (repeatable). Defaults to 6 built-in B2B/AI queries.",
    ),
    max_calls: int = typer.Option(0, "--max-calls", help="Cap total X-Ray calls (0=unlimited)."),
    reset_cursors: bool = typer.Option(False, "--reset-cursors", help="Restart X-Ray queries from page 1."),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable DEBUG logging."),
) -> None:
    """Discover new LinkedIn profile/company seeds via SerpAPI or Serper.dev X-Ray."""
    bronze_dir, db_path, _ = _default_paths()
    logger = _cli_logger(bronze_dir, verbose)
    serper = SerperXrayAdapter()
    serpapi = SerpApiXrayAdapter()
    if provider == "serper":
        adapter: SerpApiXrayAdapter = serper
    elif provider == "serpapi":
        adapter = serpapi
    else:
        adapter = serper if serper.is_configured() else serpapi
    if not adapter.is_configured():
        raise typer.BadParameter("Neither SERPER_API_KEY nor SERPAPI_KEY is configured in .env.")

    queries = tuple(query) if query else adapter.discover_seeds.__defaults__[0]
    planned_calls = len(queries) * pages
    if max_calls > 0:
        planned_calls = min(planned_calls, max_calls)

    logger.info(
        "Discover-seeds config: provider=%s | queries=%d | pages=%d | max_calls=%s | planned_calls=%d",
        adapter.provider_name,
        len(queries),
        pages,
        max_calls or "unlimited",
        planned_calls,
    )

    total_discovered = 0
    total_inserted = 0
    total_calls = 0
    t0 = time.monotonic()

    with BronzeStateDB(db_path) as db:
        with Progress(
            SpinnerColumn(),
            TextColumn("[progress.description]{task.description}"),
            BarColumn(),
            TextColumn("{task.completed}/{task.total} calls"),
            TimeElapsedColumn(),
            transient=True,
        ) as xray_progress:
            xray_task = xray_progress.add_task(
                f"X-Ray ({adapter.provider_name})", total=max(1, planned_calls)
            )

            def _commit_page(page_seeds: list[dict], calls_used: int, q: str, page_num: int) -> None:
                nonlocal total_discovered, total_inserted, total_calls
                total_calls = calls_used
                page_inserted = 0
                for s in page_seeds:
                    if db.upsert_seed_entity(s) == "inserted":
                        page_inserted += 1
                db.set_xray_next_page(adapter.provider_name, q, page_num + 1)
                total_discovered += len(page_seeds)
                total_inserted += page_inserted
                xray_progress.advance(xray_task)
                logger.info(
                    "X-Ray progress [%s]: call=%d/%d page=%d | page_seeds=%d inserted=%d | total_inserted=%d | elapsed=%.1fs",
                    adapter.provider_name,
                    calls_used,
                    planned_calls,
                    page_num,
                    len(page_seeds),
                    page_inserted,
                    total_inserted,
                    time.monotonic() - t0,
                )

            try:
                _, total_calls = adapter.discover_seeds(
                    queries=queries,
                    pages=pages,
                    max_calls=max_calls,
                    start_page_fn=None if reset_cursors else (lambda q: db.get_xray_next_page(adapter.provider_name, q)),
                    on_page=_commit_page,
                )
            except KeyboardInterrupt:
                logger.warning("INTERRUPTED (Ctrl+C) after %d calls; partial seeds already saved.", total_calls)
            except Exception as exc:
                logger.warning("X-Ray interrupted after %d calls (%s); partial seeds already saved.", total_calls, exc)
            finally:
                if total_calls > 0:
                    db.record_vendor_usage(
                        adapter.provider_name,
                        adapter.branch,
                        credits_used=float(total_calls),
                        records_fetched=total_discovered,
                    )

    logger.info(
        "X-Ray complete [%s]: duration=%.2fs calls=%d discovered=%d newly_inserted=%d",
        adapter.provider_name,
        time.monotonic() - t0,
        total_calls,
        total_discovered,
        total_inserted,
    )
    log_stage_artifacts(
        logger,
        stage="discover-seeds",
        db_path=db_path,
        outputs={"seed_db": db_path},
    )
    typer.echo(
        json.dumps(
            {
                "calls_used": total_calls,
                "discovered": total_discovered,
                "inserted": total_inserted,
            },
            indent=2,
        )
    )


@app.command()
def snowball(
    min_refs: int = typer.Option(2, "--min-refs", help="Min distinct referring seeds to promote an author."),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable DEBUG logging."),
) -> None:
    """Promote reposted/mentioned authors from raw_posts into seed_entities at $0 API cost."""
    bronze_dir, db_path, _ = _default_paths()
    logger = _cli_logger(bronze_dir, verbose)
    with BronzeStateDB(db_path) as db:
        res = db.snowball_seeds_from_posts(min_refs=min_refs)
        total_posts = db.get_status_summary()["raw_posts_total"]
    logger.info("Snowball ($0): %s", res)
    log_stage_artifacts(
        logger,
        stage="snowball",
        db_path=db_path,
        total_posts_in_db=total_posts,
        outputs={"seed_db": db_path},
    )
    typer.echo(json.dumps(res, indent=2))


@app.command()
def harvest(
    provider: str = typer.Option(
        "auto",
        "--provider",
        help="Provider to use: auto, brightdata_posts, apify, datamagnet, or rapidapi.",
    ),
    branch: str = typer.Option(
        "sustainable",
        "--branch",
        help="Branch filter: sustainable, all, or burst.",
    ),
    mode: str = typer.Option(
        "backfill",
        "--mode",
        help="Harvest mode: backfill (multi-page) or delta (Page 1 weekly sync).",
    ),
    max_pages: int = typer.Option(10, "--max-pages", help="Max pages per seed in backfill mode."),
    max_posts: int = typer.Option(100, "--max-posts", help="Max posts per profile/company batch."),
    max_credits: float = typer.Option(4900.0, "--max-credits", help="Global credit circuit breaker."),
    batch_size: int = typer.Option(25, "--batch-size", help="Profiles per batch for batch-capable providers."),
    cadence: str = typer.Option("", "--cadence", help="Filter seeds by cadence (weekly/quarterly)."),
    entity_type: str = typer.Option("", "--entity-type", help="Filter seeds: person, company, or empty for all."),
    only_unscraped: bool = typer.Option(False, "--only-unscraped", help="Only harvest seeds never scraped before."),
    limit_seeds: int = typer.Option(0, "--limit-seeds", help="Optional cap on active seeds (0=all)."),
    error_limit: int = typer.Option(5, "--error-limit", help="Consecutive provider error circuit breaker."),
    start_date: str = typer.Option("", "--start-date", help="Optional Bright Data start_date (YYYY-MM-DD)."),
    end_date: str = typer.Option("", "--end-date", help="Optional Bright Data end_date (YYYY-MM-DD)."),
    snowball_after: bool = typer.Option(
        True,
        "--snowball/--no-snowball",
        help="Run $0 snowball seed promotion after harvesting.",
    ),
    snowball_min_refs: int = typer.Option(2, "--snowball-min-refs", help="Min distinct refs for snowball promotion."),
    checkpoint_silver: bool = typer.Option(
        False,
        "--checkpoint-silver",
        help="Write incremental outputs/silver/stage2_enrich_and_rank.pending.csv after each batch.",
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable DEBUG logging."),
) -> None:
    """Harvest profile/company feeds into Bronze SQLite with failover, caps & $0 snowballing."""
    bronze_dir, db_path, audit_dir = _default_paths()
    logger = _cli_logger(bronze_dir, verbose)
    logger.info(
        "Harvest config: provider=%s | branch=%s | mode=%s | max_pages=%d | max_posts=%d | max_credits=%.1f | batch_size=%d",
        provider,
        branch,
        mode,
        max_pages,
        max_posts,
        max_credits,
        batch_size,
    )
    with BronzeStateDB(db_path) as db:
        audit = run_harvest(
            db,
            provider=provider,
            branch=branch,
            mode=mode,
            max_pages=max_pages,
            max_posts=max_posts,
            max_credits=max_credits,
            batch_size=batch_size,
            cadence=cadence,
            entity_type=entity_type,
            only_unscraped=only_unscraped,
            limit_seeds=limit_seeds,
            error_limit=error_limit,
            start_date=start_date or None,
            end_date=end_date or None,
            snowball=snowball_after,
            snowball_min_refs=snowball_min_refs,
            checkpoint_silver_dir=Path("outputs/silver") if checkpoint_silver else None,
            config_path=Path("configs/providers.yaml"),
            bronze_dir=bronze_dir,
            audit_dir=audit_dir,
            logger=logger,
        )
    typer.echo(json.dumps(audit.to_dict(), indent=2))


@app.command("export-silver")
def export_silver(
    out: Path = typer.Option(
        Path("outputs/silver"),
        "--out",
        help="Target directory for 18-column Silver CSV, JSON, Parquet, and junk_posts.csv.",
    ),
    min_chars: int = typer.Option(60, "--min-chars", help="Minimum text length for clean posts."),
    dedupe_pure_reposts: bool = typer.Option(
        True,
        "--dedupe-pure-reposts/--no-dedupe-pure-reposts",
        help="Collapse identical pure_repost bodies across seeds.",
    ),
    filter_non_english: bool = typer.Option(
        True,
        "--filter-non-english/--no-filter-non-english",
        help="Route clearly non-English posts to junk_posts.csv (on by default; pass --no-filter-non-english to keep).",
    ),
    filter_domain: bool = typer.Option(
        False,
        "--filter-domain",
        help="Optional strict domain regex filter (OFF by default).",
    ),
    include_provenance: bool = typer.Option(
        False,
        "--include-provenance",
        help="Append source_vendor and provider_branch columns (off by default to keep 18 cols).",
    ),
    overwrite: bool = typer.Option(
        False,
        "--overwrite",
        help="Overwrite existing Silver outputs instead of merging/deduplicating by post_id.",
    ),
    engine: str = typer.Option(
        "auto",
        "--engine",
        help="Export DataFrame engine: auto (switches to Polars at threshold), pandas, or polars.",
    ),
    polars_threshold: int = typer.Option(
        100_000,
        "--polars-threshold",
        help="Row threshold where --engine auto switches from Pandas to Polars (if installed).",
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable DEBUG logging."),
) -> None:
    """Export Bronze SQLite posts to the frozen 18-column Silver handoff."""
    bronze_dir, db_path, audit_dir = _default_paths()
    logger = _cli_logger(bronze_dir, verbose)
    logger.info(
        "Export-Silver config: out=%s | min_chars=%d | dedupe_pure_reposts=%s | "
        "filter_non_english=%s | filter_domain=%s | include_provenance=%s",
        out,
        min_chars,
        dedupe_pure_reposts,
        filter_non_english,
        filter_domain,
        include_provenance,
    )
    with BronzeStateDB(db_path) as db:
        summary = run_export_silver(
            db,
            out,
            audit_dir,
            logger,
            min_chars=min_chars,
            dedupe_pure_reposts=dedupe_pure_reposts,
            filter_non_english=filter_non_english,
            filter_domain=filter_domain,
            include_provenance=include_provenance,
            overwrite=overwrite,
            engine=engine,
            polars_threshold=polars_threshold,
        )
    typer.echo(json.dumps(summary, indent=2))


@app.command("recover-snapshots")
def recover_snapshots(
    snapshot_id: list[str] = typer.Option(
        [],
        "--snapshot-id",
        "-s",
        help="Specific Bright Data snapshot ID(s) to recover (optional; defaults to pending_snapshots.json).",
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable DEBUG logging."),
) -> None:
    """Poll and ingest any timed-out Bright Data snapshots without re-triggering."""
    bronze_dir, db_path, audit_dir = _default_paths()
    logger = _cli_logger(bronze_dir, verbose)
    with BronzeStateDB(db_path) as db:
        audit = recover_pending_snapshots(
            db,
            bronze_dir,
            audit_dir,
            logger,
            snapshot_ids=snapshot_id or None,
        )
    typer.echo(json.dumps(audit.to_dict(), indent=2))


@app.command("burst-crustdata")
def burst_crustdata(
    keyword: list[str] = typer.Option([], "--keyword", "-k", help="Keyword query (repeatable)."),
    limit: int = typer.Option(20, "--limit", help="Posts per keyword request."),
    pages: int = typer.Option(1, "--pages", help="Pages per keyword."),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable DEBUG logging."),
) -> None:
    """One-time burst: pull LinkedIn posts & auto-seed authors via Crustdata ($20 trial)."""
    bronze_dir, db_path, audit_dir = _default_paths()
    logger = _cli_logger(bronze_dir, verbose)
    kws = tuple(keyword) if keyword else DEFAULT_CRUSTDATA_KEYWORDS
    with BronzeStateDB(db_path) as db:
        audit = run_crustdata_burst(
            db, keywords=kws, limit=limit, pages=pages, bronze_dir=bronze_dir, audit_dir=audit_dir, logger=logger
        )
    typer.echo(json.dumps(audit.to_dict(), indent=2))


@app.command("enrich-posts-burst")
def enrich_posts_burst(
    limit: int = typer.Option(100, "--limit", help="Max dormant /posts/ URLs to enrich."),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable DEBUG logging."),
) -> None:
    """One-time burst: enrich dormant /posts/ URLs via linkedinscraperapi.com (1,000 free calls)."""
    bronze_dir, db_path, audit_dir = _default_paths()
    logger = _cli_logger(bronze_dir, verbose)
    with BronzeStateDB(db_path) as db:
        audit = run_linkedin_post_enrich_burst(
            db, limit=limit, bronze_dir=bronze_dir, audit_dir=audit_dir, logger=logger
        )
    typer.echo(json.dumps(audit.to_dict(), indent=2))


@app.command("run-all")
def run_all(
    include_burst: bool = typer.Option(
        True,
        "--include-burst/--sustainable-only",
        help="Include one-time burst APIs (Serper, Crustdata, LinkedInScraperAPI, DataMagnet).",
    ),
    mode: str = typer.Option(
        "backfill",
        "--mode",
        help="Harvest mode: backfill (unscraped seeds first) or delta (refresh active seeds).",
    ),
    skip_bootstrap: bool = typer.Option(
        False,
        "--skip-bootstrap",
        help="Skip Stage 1 bootstrap when starting from pre-shared seeds or X-Ray only.",
    ),
    filter_non_english: bool = typer.Option(
        True,
        "--filter-non-english/--no-filter-non-english",
        help="Route clearly non-English posts to junk_posts.csv (on by default).",
    ),
    discover_pages: int = typer.Option(3, "--discover-pages", help="X-Ray pages per query (0 to skip)."),
    discover_max_calls: int = typer.Option(30, "--discover-max-calls", help="Max X-Ray calls."),
    crustdata_limit: int = typer.Option(25, "--crustdata-limit", help="Posts per Crustdata keyword."),
    enrich_limit: int = typer.Option(200, "--enrich-limit", help="Max dormant /posts/ URLs to enrich."),
    max_posts: int = typer.Option(100, "--max-posts", help="Max posts per entity in harvest."),
    max_credits: float = typer.Option(5000.0, "--max-credits", help="Harvest credit circuit breaker."),
    batch_size: int = typer.Option(25, "--batch-size", help="Bright Data batch size."),
    out: Path = typer.Option(Path("outputs/silver"), "--out", help="Silver export directory."),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable DEBUG logging."),
) -> None:
    """Unattended end-to-end orchestrator: Bootstrap -> X-Ray -> Burst -> Harvest -> Recover -> Snowball -> Silver."""
    bronze_dir, db_path, audit_dir = _default_paths()
    logger = _cli_logger(bronze_dir, verbose)
    t0 = time.monotonic()
    branch_mode = "all" if include_burst else "sustainable"
    logger.info(
        "RUN-ALL START: branch=%s | discover_pages=%d | max_posts=%d | max_credits=%.1f",
        branch_mode,
        discover_pages,
        max_posts,
        max_credits,
    )

    with BronzeStateDB(db_path) as db:
        # Stage 1: Bootstrap curated YAML + optional V1 outputs
        s1 = time.monotonic()
        v1_file = Path("outputs/stage2_enrich_and_rank.json")
        yaml_file = Path("configs/seed_sources.yaml")
        existing_active = db.get_status_summary()["seed_entities_active"]
        if skip_bootstrap:
            logger.info("[STAGE 1/7] SKIPPED (--skip-bootstrap); existing active seeds=%d", existing_active)
        elif not v1_file.exists() and not yaml_file.exists():
            logger.info(
                "[STAGE 1/7] SKIPPED (no local seed files found); auto-resuming from Stage 2 (X-Ray discovery)."
            )
        else:
            if not v1_file.exists():
                logger.info(
                    "[STAGE 1/7] STARTING: Fresh/client bootstrap (YAML=%s, existing_active=%d)",
                    yaml_file,
                    existing_active,
                )
            else:
                logger.info("[STAGE 1/7] STARTING: Bootstrap curated YAML + V1 seeds")
            run_bootstrap(db, v1_file, yaml_file, audit_dir, logger)
            logger.info("[STAGE 1/7] COMPLETE in %.2fs", time.monotonic() - s1)

        # Stage 2: X-Ray seed discovery (resumes from saved page cursor to avoid re-fetching)
        s2 = time.monotonic()
        logger.info("[STAGE 2/7] STARTING: X-Ray seed discovery (unvisited pages first)")
        if discover_pages > 0:
            serper = SerperXrayAdapter()
            serpapi = SerpApiXrayAdapter()
            xray = serper if (include_burst and serper.is_configured()) else serpapi
            if xray.is_configured():
                try:
                    def _xray_page(page_seeds: list[dict], calls_used: int, q: str, page_num: int) -> None:
                        for s in page_seeds:
                            db.upsert_seed_entity(s)
                        db.set_xray_next_page(xray.provider_name, q, page_num + 1)

                    seeds, calls = xray.discover_seeds(
                        pages=discover_pages,
                        max_calls=discover_max_calls,
                        start_page_fn=lambda q: db.get_xray_next_page(xray.provider_name, q),
                        on_page=_xray_page,
                    )
                    if calls > 0:
                        db.record_vendor_usage(
                            xray.provider_name, xray.branch, credits_used=float(calls), records_fetched=len(seeds)
                        )
                    logger.info("[STAGE 2/7] COMPLETE (%s) in %.2fs | calls=%d seeds=%d", xray.provider_name, time.monotonic() - s2, calls, len(seeds))
                except Exception as exc:
                    logger.warning("[STAGE 2/7] X-Ray failed safely (%s); continuing.", exc)
        else:
            logger.info("[STAGE 2/7] SKIPPED (discover_pages=0)")

        # Stage 3: Optional one-time burst stages (newer Crustdata posts + unenriched /posts/ URLs)
        s3 = time.monotonic()
        logger.info("[STAGE 3/7] STARTING: One-time burst enrichment (include_burst=%s)", include_burst)
        if include_burst:
            try:
                run_crustdata_burst(
                    db, limit=crustdata_limit, pages=1, bronze_dir=bronze_dir, audit_dir=audit_dir, logger=logger
                )
            except Exception as exc:
                logger.warning("[STAGE 3/7] Crustdata failed safely (%s); continuing.", exc)
            try:
                run_linkedin_post_enrich_burst(
                    db, limit=enrich_limit, bronze_dir=bronze_dir, audit_dir=audit_dir, logger=logger
                )
            except Exception as exc:
                logger.warning("[STAGE 3/7] LinkedInScraperAPI failed safely (%s); continuing.", exc)
        logger.info("[STAGE 3/7] COMPLETE in %.2fs", time.monotonic() - s3)

        # Stage 4: Multi-branch unscraped harvest with automatic failover
        s4 = time.monotonic()
        logger.info("[STAGE 4/7] STARTING: Multi-branch harvest (only_unscraped=True, branch=%s)", branch_mode)
        harvest_audit = run_harvest(
            db,
            provider="auto",
            branch=branch_mode,
            mode=mode,
            max_pages=10,
            max_posts=max_posts,
            max_credits=max_credits,
            batch_size=batch_size,
            only_unscraped=(mode == "backfill"),
            snowball=False,
            config_path=Path("configs/providers.yaml"),
            bronze_dir=bronze_dir,
            audit_dir=audit_dir,
            logger=logger,
        )
        logger.info("[STAGE 4/7] COMPLETE in %.2fs | fetched=%d inserted=%d", time.monotonic() - s4, harvest_audit.fetched, harvest_audit.inserted)

        # Stage 5: Recover any timed-out Bright Data snapshots
        s5 = time.monotonic()
        logger.info("[STAGE 5/7] STARTING: Timed-out Bright Data snapshot recovery")
        recover_pending_snapshots(db, bronze_dir, audit_dir, logger)
        logger.info("[STAGE 5/7] COMPLETE in %.2fs", time.monotonic() - s5)

        # Stage 6: $0 Snowball + Stage 7: Silver Export
        s6 = time.monotonic()
        logger.info("[STAGE 6/7] STARTING: $0 Snowball seed promotion")
        sb = db.snowball_seeds_from_posts(min_refs=2)
        logger.info("[STAGE 6/7] COMPLETE in %.2fs | %s", time.monotonic() - s6, sb)

        s7 = time.monotonic()
        logger.info("[STAGE 7/7] STARTING: 18-column Silver export & attribution report")
        silver_summary = run_export_silver(
            db,
            out,
            audit_dir,
            logger,
            dedupe_pure_reposts=True,
            filter_non_english=filter_non_english,
        )
        final_status = db.get_status_summary()
        logger.info("[STAGE 7/7] COMPLETE in %.2fs", time.monotonic() - s7)

    logger.info(
        "RUN-ALL COMPLETE in %.2fs | total_posts_in_db=%d | clean_csv_rows=%d | junk_csv_rows=%d",
        time.monotonic() - t0,
        final_status["raw_posts_total"],
        silver_summary["clean_posts"],
        silver_summary["junk_posts"],
    )
    typer.echo(
        json.dumps(
            {
                "duration_seconds": round(time.monotonic() - t0, 2),
                "harvest": harvest_audit.to_dict(),
                "snowball": sb,
                "silver": silver_summary,
                "status": final_status,
            },
            indent=2,
        )
    )


@app.command()
def doctor() -> None:
    """Preflight check: API key readiness, cumulative vendor usage, and unscraped seed counts."""
    import os
    from pulse_ingest.adapters.crustdata import CrustdataPostAdapter
    from pulse_ingest.adapters.linkedin_scraper_api import LinkedInScraperApiAdapter

    _, db_path, _ = _default_paths()
    checks = [
        ("brightdata_posts", "sustainable", "BRIGHTDATA_API_KEY", bool(os.getenv("BRIGHTDATA_API_KEY") or os.getenv("BRIGHTDATA_TOKEN"))),
        ("apify", "sustainable", "APIFY_TOKEN", bool(os.getenv("APIFY_TOKEN") and os.getenv("APIFY_TOKEN") != "YOUR_APIFY_TOKEN")),
        ("serpapi_xray", "sustainable", "SERPAPI_KEY", SerpApiXrayAdapter().is_configured()),
        ("serper_xray", "burst", "SERPER_API_KEY", SerperXrayAdapter().is_configured()),
        ("crustdata", "burst", "CRUSTDATA_API_KEY", CrustdataPostAdapter().is_configured()),
        ("linkedin_scraper_api", "burst", "LINKEDIN_SCRAPER_API_KEY", LinkedInScraperApiAdapter().is_configured()),
        ("datamagnet", "burst", "DATAMAGNET_API_KEY", bool(os.getenv("DATAMAGNET_API_KEY") and os.getenv("DATAMAGNET_API_KEY") != "YOUR_DATAMAGNET_API_KEY")),
        ("rapidapi", "burst", "RAPIDAPI_KEY", bool(os.getenv("RAPIDAPI_KEY") and os.getenv("RAPIDAPI_KEY") != "YOUR_RAPIDAPI_KEY")),
    ]
    report: dict = {
        "providers": [{"provider": p, "branch": b, "env_var": env, "configured": ok} for p, b, env, ok in checks]
    }
    if db_path.exists():
        with BronzeStateDB(db_path) as db:
            report["status"] = db.get_status_summary()
            report["unscraped_active"] = {
                "person": len(db.list_active_seeds(entity_type="person", only_unscraped=True)),
                "company": len(db.list_active_seeds(entity_type="company", only_unscraped=True)),
            }
            report["vendor_usage"] = db.get_all_vendor_usage()
    typer.echo(json.dumps(report, indent=2))


@app.command()
def status() -> None:
    """Print Bronze SQLite totals (seed entities, raw posts, fetch runs, credits)."""
    _, db_path, _ = _default_paths()
    if not db_path.exists():
        typer.echo(f"No Bronze DB found at {db_path}. Run `pulse bootstrap` first.")
        raise typer.Exit(code=1)
    with BronzeStateDB(db_path) as db:
        typer.echo(json.dumps(db.get_status_summary(), indent=2))
