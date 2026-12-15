import json
from pathlib import Path

import typer
from dotenv import load_dotenv

from pulse_ingest.core.logging_utils import setup_logging
from pulse_ingest.pipelines.benchmark import ADAPTER_REGISTRY, run_benchmark
from pulse_ingest.pipelines.bootstrap import run_bootstrap
from pulse_ingest.pipelines.export_silver import run_export_silver
from pulse_ingest.pipelines.harvest import run_harvest
from pulse_ingest.storage.state_db import BronzeStateDB

app = typer.Typer(
    name="pulse",
    help="Entity-first social media data ingestion & Bronze-to-Silver pipeline.",
    no_args_is_help=True,
)


def _default_paths() -> tuple[Path, Path, Path]:
    root = Path.cwd()
    bronze_dir = root / "outputs" / "bronze"
    db_path = bronze_dir / "v2_state.sqlite"
    audit_dir = bronze_dir / "run_audits"
    return bronze_dir, db_path, audit_dir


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
    logger = setup_logging(verbose=verbose, log_file=bronze_dir / "pulse.log")
    logger.info("Bootstrap config: from_v1=%s | lists=%s | db=%s", from_v1, lists, db_path)
    with BronzeStateDB(db_path) as db:
        run_bootstrap(db, from_v1, lists, audit_dir, logger)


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
    logger = setup_logging(verbose=verbose, log_file=bronze_dir / "pulse.log")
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
    typer.echo(json.dumps(summary, indent=2))


@app.command()
def harvest(
    provider: str = typer.Option(
        "auto",
        "--provider",
        help="Provider to use: auto, apify, datamagnet, or rapidapi.",
    ),
    mode: str = typer.Option(
        "delta",
        "--mode",
        help="Harvest mode: delta (Page 1 weekly sync) or backfill (multi-page).",
    ),
    max_pages: int = typer.Option(3, "--max-pages", help="Max pages per seed in backfill mode."),
    max_posts: int = typer.Option(20, "--max-posts", help="Max posts per page."),
    max_credits: float = typer.Option(500.0, "--max-credits", help="Global credit circuit breaker."),
    cadence: str = typer.Option("", "--cadence", help="Filter seeds by cadence (weekly/quarterly)."),
    limit_seeds: int = typer.Option(0, "--limit-seeds", help="Optional cap on active seeds (0=all)."),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable DEBUG logging."),
) -> None:
    """Harvest profile/company feeds into Bronze SQLite with watermark & credit guardrails."""
    bronze_dir, db_path, audit_dir = _default_paths()
    logger = setup_logging(verbose=verbose, log_file=bronze_dir / "pulse.log")
    logger.info(
        "Harvest config: provider=%s | mode=%s | max_pages=%d | max_posts=%d | max_credits=%.1f",
        provider,
        mode,
        max_pages,
        max_posts,
        max_credits,
    )
    with BronzeStateDB(db_path) as db:
        audit = run_harvest(
            db,
            provider=provider,
            mode=mode,
            max_pages=max_pages,
            max_posts=max_posts,
            max_credits=max_credits,
            cadence=cadence,
            limit_seeds=limit_seeds,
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
        False,
        "--filter-non-english",
        help="Route clearly non-English posts to junk_posts.csv.",
    ),
    filter_domain: bool = typer.Option(
        False,
        "--filter-domain",
        help="Optional strict domain regex filter (OFF by default).",
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable DEBUG logging."),
) -> None:
    """Export Bronze SQLite posts to the frozen 18-column Silver handoff."""
    bronze_dir, db_path, audit_dir = _default_paths()
    logger = setup_logging(verbose=verbose, log_file=bronze_dir / "pulse.log")
    logger.info(
        "Export-Silver config: out=%s | min_chars=%d | dedupe_pure_reposts=%s | "
        "filter_non_english=%s | filter_domain=%s",
        out,
        min_chars,
        dedupe_pure_reposts,
        filter_non_english,
        filter_domain,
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
        )
    typer.echo(json.dumps(summary, indent=2))


@app.command()
def status() -> None:
    """Print Bronze SQLite totals (seed entities, raw posts, fetch runs, credits)."""
    _, db_path, _ = _default_paths()
    if not db_path.exists():
        typer.echo(f"No Bronze DB found at {db_path}. Run `pulse bootstrap` first.")
        raise typer.Exit(code=1)
    with BronzeStateDB(db_path) as db:
        typer.echo(json.dumps(db.get_status_summary(), indent=2))
