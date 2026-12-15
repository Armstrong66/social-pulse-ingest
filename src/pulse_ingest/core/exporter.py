import csv
import logging
import os
import tempfile
import time
from pathlib import Path

import pandas as pd

OUTPUT_COLUMNS = [
    "post_id",
    "post_url",
    "published_at",
    "post_type",
    "full_text",
    "repost_thoughts",
    "hashtags",
    "author_name",
    "author_profile_url",
    "author_headline",
    "author_seniority",
    "author_icp_tier",
    "reactions",
    "comments",
    "reposts",
    "engagement_score",
    "velocity_score",
    "engagement_tier",
]
JUNK_COLUMNS = [*OUTPUT_COLUMNS, "junk_reason"]


def atomic_write_text(path: Path, content: str, encoding: str = "utf-8") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            dir=path.parent,
            prefix=f".{path.stem}_",
            suffix=".tmp",
            delete=False,
            encoding=encoding,
            newline="",
        ) as tmp_file:
            tmp_path = tmp_file.name
            tmp_file.write(content)
        for attempt in range(4):
            try:
                os.replace(tmp_path, path)
                break
            except PermissionError:
                if attempt == 3:
                    raise
                time.sleep(0.25)
    except BaseException:
        if tmp_path and os.path.exists(tmp_path):
            os.unlink(tmp_path)
        raise


def write_csv_with_fallback(path: Path, dataframe: pd.DataFrame) -> Path:
    """Write CSV atomically with QUOTE_ALL; fall back to `.pending.csv` if locked by Excel."""
    csv_text = dataframe.to_csv(index=False, quoting=csv.QUOTE_ALL)
    pending = path.with_suffix(".pending.csv")
    try:
        atomic_write_text(path, csv_text, encoding="utf-8")
        if pending.exists():
            pending.unlink()
        return path
    except PermissionError:
        atomic_write_text(pending, csv_text, encoding="utf-8")
        return pending


def export_silver_datasets(
    clean_df: pd.DataFrame,
    junk_df: pd.DataFrame,
    out_dir: Path,
    logger: logging.Logger,
) -> dict[str, str]:
    """Export 18-column Silver CSV, JSON, Parquet, and junk_posts.csv with round-trip verification."""
    out_dir.mkdir(parents=True, exist_ok=True)
    clean_df = clean_df.reindex(columns=OUTPUT_COLUMNS)
    junk_df = junk_df.reindex(columns=JUNK_COLUMNS)

    json_path = out_dir / "stage2_enrich_and_rank.json"
    atomic_write_text(
        json_path,
        clean_df.to_json(orient="records", indent=2, force_ascii=False),
        encoding="utf-8",
    )

    parquet_path = out_dir / "stage2_enrich_and_rank.parquet"
    clean_df.to_parquet(parquet_path, index=False)

    csv_target = out_dir / "stage2_enrich_and_rank.csv"
    csv_written = write_csv_with_fallback(csv_target, clean_df)
    if csv_written != csv_target:
        logger.warning(
            "Target CSV '%s' is locked; wrote fallback '%s' (auto-syncs when unlocked).",
            csv_target.name,
            csv_written.name,
        )

    junk_target = out_dir / "junk_posts.csv"
    junk_written = write_csv_with_fallback(junk_target, junk_df)
    if junk_written != junk_target:
        logger.warning(
            "Target junk CSV '%s' is locked; wrote fallback '%s'.",
            junk_target.name,
            junk_written.name,
        )

    # Round-trip row-count verification
    verified_rows = len(pd.read_csv(csv_written, dtype={"post_id": str}))
    if verified_rows != len(clean_df):
        raise RuntimeError(
            f"Silver CSV round-trip mismatch: expected {len(clean_df)} rows, read {verified_rows}."
        )

    return {
        "csv": str(csv_written),
        "json": str(json_path),
        "parquet": str(parquet_path),
        "junk_csv": str(junk_written),
    }
