import csv
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import yaml

from pulse_ingest.core.logging_utils import RunAudit
from pulse_ingest.core.urls import canonical_url, extract_entity_id
from pulse_ingest.storage.state_db import BronzeStateDB


def _infer_entity_type(profile_url: str) -> str:
    return "company" if "/company/" in profile_url.lower() else "person"


def _load_v1_rows(v1_path: Path, logger: logging.Logger) -> list[dict]:
    if not v1_path.exists():
        logger.info("No V1 legacy file at %s (normal for fresh/client runs); skipping V1 import.", v1_path)
        return []
    if v1_path.suffix.lower() == ".json":
        data = json.loads(v1_path.read_text(encoding="utf-8-sig"))
        return data if isinstance(data, list) else []
    with v1_path.open(encoding="utf-8-sig", newline="") as fh:
        return list(csv.DictReader(fh))


def _load_yaml_seeds(yaml_path: Path, logger: logging.Logger) -> list[dict]:
    if not yaml_path.exists():
        logger.warning("Seed YAML file not found, skipping: %s", yaml_path)
        return []
    payload = yaml.safe_load(yaml_path.read_text(encoding="utf-8")) or {}
    entities = payload.get("entities", [])
    return entities if isinstance(entities, list) else []


def run_bootstrap(
    db: BronzeStateDB,
    v1_path: Path | None,
    yaml_path: Path | None,
    audit_dir: Path,
    logger: logging.Logger,
) -> RunAudit:
    """Populate `seed_entities` in SQLite from V1 outputs and curated YAML lists."""
    run_id = f"bootstrap_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    audit = RunAudit(run_id=run_id, stage="bootstrap")

    if v1_path is not None:
        v1_rows = _load_v1_rows(v1_path, logger)
        logger.info("Loaded %d rows from V1 source: %s", len(v1_rows), v1_path)
        for row in v1_rows:
            audit.fetched += 1
            raw_url = row.get("author_profile_url") or row.get("profile_url") or ""
            profile_url = canonical_url(raw_url)
            if not profile_url or "linkedin.com/" not in profile_url:
                audit.record_drop(
                    "invalid_or_missing_profile_url",
                    f"author={row.get('author_name', 'Unknown')} url={raw_url!r}",
                    logger,
                )
                continue

            entity_id = extract_entity_id(profile_url)
            outcome = db.upsert_seed_entity(
                {
                    "entity_id": entity_id,
                    "entity_type": _infer_entity_type(profile_url),
                    "profile_url": profile_url,
                    "display_name": str(row.get("author_name") or ""),
                    "headline": str(row.get("author_headline") or ""),
                    "icp_tier": str(row.get("author_icp_tier") or "Tier_3_Other"),
                    "source": "v1_bootstrap",
                }
            )
            if outcome == "inserted":
                audit.inserted += 1
                logger.debug("SEED INSERT [v1]: %s (%s)", entity_id, row.get("author_name", ""))
            else:
                audit.updated += 1
                logger.debug("SEED UPDATE [v1]: %s", entity_id)

    if yaml_path is not None:
        yaml_entities = _load_yaml_seeds(yaml_path, logger)
        logger.info("Loaded %d curated entities from YAML: %s", len(yaml_entities), yaml_path)
        for item in yaml_entities:
            audit.fetched += 1
            profile_url = canonical_url(item.get("profile_url", ""))
            if not profile_url:
                audit.record_drop("invalid_yaml_seed", str(item), logger)
                continue
            entity_id = extract_entity_id(profile_url)
            outcome = db.upsert_seed_entity(
                {
                    "entity_id": entity_id,
                    "entity_type": item.get("entity_type") or _infer_entity_type(profile_url),
                    "profile_url": profile_url,
                    "display_name": item.get("display_name", ""),
                    "headline": item.get("headline", ""),
                    "icp_tier": item.get("icp_tier", "Tier_2_Practitioner"),
                    "source": item.get("source", "curated_yaml"),
                }
            )
            if outcome == "inserted":
                audit.inserted += 1
                logger.debug("SEED INSERT [yaml]: %s", entity_id)
            else:
                audit.updated += 1

    audit.write_report(audit_dir)
    audit.log_summary(logger)
    return audit
