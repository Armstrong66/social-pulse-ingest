import json
from pathlib import Path

import typer
from dotenv import load_dotenv

from pulse_ingest.core.logging_utils import setup_logging
from pulse_ingest.pipelines.benchmark import ADAPTER_REGISTRY, run_benchmark
from pulse_ingest.pipelines.bootstrap import run_bootstrap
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
def status() -> None:
    """Print Bronze SQLite totals (seed entities, raw posts, fetch runs, credits)."""
    _, db_path, _ = _default_paths()
    if not db_path.exists():
        typer.echo(f"No Bronze DB found at {db_path}. Run `pulse bootstrap` first.")
        raise typer.Exit(code=1)
    with BronzeStateDB(db_path) as db:
        typer.echo(json.dumps(db.get_status_summary(), indent=2))
