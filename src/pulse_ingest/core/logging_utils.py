import json
import logging
import sys
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path


def setup_logging(
    verbose: bool = False,
    log_file: Path | None = None,
    latest_log_file: Path | None = Path("outputs/logs/latest_run.log"),
    logger_name: str = "pulse_ingest",
) -> logging.Logger:
    """Configure console, append history log, and overwritable latest-run log file."""
    logger = logging.getLogger(logger_name)
    logger.setLevel(logging.DEBUG if verbose else logging.INFO)
    logger.handlers.clear()
    logger.propagate = False

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ",
    )
    console = logging.StreamHandler(sys.stdout)
    console.setLevel(logging.DEBUG if verbose else logging.INFO)
    console.setFormatter(formatter)
    logger.addHandler(console)

    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        fh = logging.FileHandler(log_file, encoding="utf-8")
        fh.setLevel(logging.DEBUG)
        fh.setFormatter(formatter)
        logger.addHandler(fh)

    if latest_log_file is not None:
        latest_log_file.parent.mkdir(parents=True, exist_ok=True)
        lfh = logging.FileHandler(latest_log_file, mode="w", encoding="utf-8")
        lfh.setLevel(logging.DEBUG)
        lfh.setFormatter(formatter)
        logger.addHandler(lfh)

    return logger


@dataclass
class RunAudit:
    """Tracks ingested, updated, dropped, and anomalous items plus total run duration."""

    run_id: str
    stage: str
    started_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
    _start_mono: float = field(default_factory=time.monotonic, repr=False)
    fetched: int = 0
    inserted: int = 0
    updated: int = 0
    unchanged: int = 0
    skipped: Counter = field(default_factory=Counter)
    dropped: Counter = field(default_factory=Counter)
    anomalies: list[dict] = field(default_factory=list)
    per_seed: dict[str, dict] = field(default_factory=dict)

    @property
    def duration_seconds(self) -> float:
        return round(time.monotonic() - self._start_mono, 2)

    def record_seed_stats(
        self,
        entity_id: str,
        source: str,
        *,
        fetched: int = 0,
        inserted: int = 0,
        updated: int = 0,
        errors: int = 0,
    ) -> None:
        entry = self.per_seed.setdefault(
            entity_id,
            {"source": source, "fetched": 0, "inserted": 0, "updated": 0, "errors": 0},
        )
        entry["fetched"] += fetched
        entry["inserted"] += inserted
        entry["updated"] += updated
        entry["errors"] += errors

    def record_skip(self, reason: str, detail: str = "", logger: logging.Logger | None = None) -> None:
        self.skipped[reason] += 1
        if logger and detail:
            logger.debug("SKIP [%s]: %s", reason, detail)

    def record_drop(self, reason: str, detail: str = "", logger: logging.Logger | None = None) -> None:
        self.dropped[reason] += 1
        if logger:
            logger.warning("DROP [%s]: %s", reason, detail)

    def record_anomaly(
        self, kind: str, entity_or_post_id: str, detail: str, logger: logging.Logger | None = None
    ) -> None:
        entry = {"kind": kind, "id": entity_or_post_id, "detail": detail}
        self.anomalies.append(entry)
        if logger:
            logger.warning("ANOMALY [%s] (%s): %s", kind, entity_or_post_id, detail)

    def to_dict(self) -> dict:
        return {
            "run_id": self.run_id,
            "stage": self.stage,
            "started_at": self.started_at,
            "finished_at": datetime.now(timezone.utc).isoformat(),
            "duration_seconds": self.duration_seconds,
            "fetched": self.fetched,
            "inserted": self.inserted,
            "updated": self.updated,
            "unchanged": self.unchanged,
            "skipped": dict(self.skipped),
            "dropped": dict(self.dropped),
            "anomaly_count": len(self.anomalies),
            "anomalies": self.anomalies[:100],
            "per_seed": self.per_seed,
        }

    def write_report(self, audit_dir: Path) -> Path:
        audit_dir.mkdir(parents=True, exist_ok=True)
        path = audit_dir / f"{self.run_id}.json"
        path.write_text(json.dumps(self.to_dict(), indent=2), encoding="utf-8")
        return path

    def log_summary(self, logger: logging.Logger) -> None:
        logger.info(
            "AUDIT [%s | %s] duration=%.2fs fetched=%d inserted=%d updated=%d unchanged=%d "
            "skipped=%s dropped=%s anomalies=%d",
            self.stage,
            self.run_id,
            self.duration_seconds,
            self.fetched,
            self.inserted,
            self.updated,
            self.unchanged,
            dict(self.skipped),
            dict(self.dropped),
            len(self.anomalies),
        )


def log_stage_artifacts(
    logger: logging.Logger,
    *,
    stage: str,
    audit_path: Path | None = None,
    db_path: Path | None = None,
    total_posts_in_db: int | None = None,
    outputs: dict[str, str | Path] | None = None,
) -> None:
    """Log exact locations of logs, state DB, audit report, and stage outputs before a stage exits."""
    log_files = [
        h.baseFilename for h in logger.handlers if isinstance(h, logging.FileHandler)
    ]
    parts: list[str] = []
    if total_posts_in_db is not None:
        parts.append(f"total_posts_in_db={total_posts_in_db}")
    if db_path is not None:
        parts.append(f"db={db_path}")
    if audit_path is not None:
        parts.append(f"audit={audit_path}")
    if log_files:
        parts.append(f"logs={log_files}")
    if outputs:
        parts.append(f"outputs={ {k: str(v) for k, v in outputs.items()} }")
    logger.info("STAGE ARTIFACTS [%s]: %s", stage, " | ".join(parts))
