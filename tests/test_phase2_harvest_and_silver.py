import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from pulse_ingest.adapters.base import FetchPageResult, NormalizedRawPost
from pulse_ingest.core.exporter import OUTPUT_COLUMNS
from pulse_ingest.core.logging_utils import setup_logging
from pulse_ingest.pipelines.export_silver import run_export_silver
from pulse_ingest.pipelines.harvest import run_harvest
from pulse_ingest.storage.state_db import BronzeStateDB


class StubHarvestAdapter:
    def __init__(self, provider_name: str, pages_by_cursor: dict[str, FetchPageResult]) -> None:
        self.provider_name = provider_name
        self.pages_by_cursor = pages_by_cursor
        self.calls: list[tuple[str, str]] = []

    def is_configured(self) -> bool:
        return True

    def fetch_page(self, entity, cursor="", max_posts=20, bronze_dir=None, run_id=""):
        self.calls.append((entity["entity_id"], cursor))
        return self.pages_by_cursor[cursor]


class Phase2HarvestAndSilverTests(unittest.TestCase):
    def _make_post(self, post_id: str, entity_id: str, text: str, **kwargs) -> NormalizedRawPost:
        return NormalizedRawPost(
            post_id=post_id,
            post_url=f"https://linkedin.com/posts/u_activity-{post_id}",
            entity_id=entity_id,
            author_name=kwargs.pop("author_name", "Alex"),
            author_profile_url=kwargs.pop("author_profile_url", f"https://linkedin.com/{entity_id.replace(':', '/')}"),
            author_headline=kwargs.pop("author_headline", "Vice President of Marketing | B2B AI"),
            full_text=text,
            **kwargs,
        )

    def test_harvest_auto_routes_company_to_datamagnet_and_respects_max_credits(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            logger = setup_logging(verbose=False)
            with BronzeStateDB(root / "v2.sqlite") as db:
                db.upsert_seed_entity(
                    {
                        "entity_id": "company:clay-hq",
                        "entity_type": "company",
                        "profile_url": "https://linkedin.com/company/clay-hq",
                        "display_name": "Clay",
                        "source": "curated_company",
                    }
                )
                db.upsert_seed_entity(
                    {
                        "entity_id": "in:henryhund",
                        "entity_type": "person",
                        "profile_url": "https://linkedin.com/in/henryhund",
                        "display_name": "Henry Hund",
                        "source": "v1_bootstrap",
                    }
                )

                dm = StubHarvestAdapter(
                    "datamagnet",
                    {
                        "": FetchPageResult(
                            provider="datamagnet",
                            entity_id="company:clay-hq",
                            posts=[self._make_post("7538590376757108736", "company:clay-hq", "Clay AI GTM workflows. " * 4)],
                            credits_used=1.0,
                        )
                    },
                )
                ap = StubHarvestAdapter(
                    "apify",
                    {
                        "": FetchPageResult(
                            provider="apify",
                            entity_id="in:henryhund",
                            posts=[self._make_post("7538590376757108737", "in:henryhund", "Agentic AI systems. " * 4)],
                            credits_used=1.0,
                        )
                    },
                )
                audit = run_harvest(
                    db,
                    provider="auto",
                    branch="all",
                    mode="delta",
                    max_credits=1.0,
                    bronze_dir=root / "bronze",
                    audit_dir=root / "audits",
                    logger=logger,
                    adapters_override={"datamagnet": dm, "apify": ap},
                )
                self.assertEqual(len(dm.calls), 1)
                # max_credits=1.0 reached after company:clay-hq, so person seed was not called
                self.assertEqual(len(ap.calls), 0)
                self.assertEqual(audit.inserted, 1)

    def test_harvest_delta_ignores_pinned_zone_then_stops_on_known_streak(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            logger = setup_logging(verbose=False)
            with BronzeStateDB(root / "v2.sqlite") as db:
                db.upsert_seed_entity(
                    {
                        "entity_id": "in:alex",
                        "entity_type": "person",
                        "profile_url": "https://linkedin.com/in/alex",
                        "display_name": "Alex",
                    }
                )
                now_iso = datetime.now(timezone.utc).isoformat()
                for pid in ("100", "101", "102", "103"):
                    db.upsert_raw_post(
                        {
                            "post_id": pid,
                            "content_hash": f"h{pid}",
                            "entity_id": "in:alex",
                            "post_url": f"https://linkedin.com/posts/alex_activity-{pid}",
                            "scraped_at": now_iso,
                            "full_text": "Existing post body " * 5,
                        }
                    )

                # First 3 items are pinned/top zone (known), 4th is new ("200"), then 3 knowns trigger stop
                posts = [
                    self._make_post("100", "in:alex", "Pinned old post. " * 4, is_pinned=True),
                    self._make_post("101", "in:alex", "Top item 2. " * 4),
                    self._make_post("102", "in:alex", "Top item 3. " * 4),
                    self._make_post("200", "in:alex", "Brand new post after pinned zone! " * 4),
                    self._make_post("100", "in:alex", "Known 1. " * 4),
                    self._make_post("101", "in:alex", "Known 2. " * 4),
                    self._make_post("103", "in:alex", "Known 3. " * 4),
                    self._make_post("201", "in:alex", "Should not be reached after streak=3. " * 4),
                ]
                ap = StubHarvestAdapter(
                    "apify",
                    {"": FetchPageResult(provider="apify", entity_id="in:alex", posts=posts, credits_used=1.0)},
                )
                audit = run_harvest(
                    db,
                    provider="apify",
                    mode="delta",
                    bronze_dir=root / "bronze",
                    audit_dir=root / "audits",
                    logger=logger,
                    adapters_override={"apify": ap},
                )
                self.assertTrue(db.has_post("200"))
                self.assertFalse(db.has_post("201"))
                self.assertEqual(audit.inserted, 1)

    def test_export_silver_emits_18_columns_dedupes_pure_reposts_and_routes_junk(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            logger = setup_logging(verbose=False)
            with BronzeStateDB(root / "v2.sqlite") as db:
                db.upsert_seed_entity(
                    {
                        "entity_id": "in:vp",
                        "entity_type": "person",
                        "profile_url": "https://linkedin.com/in/vp",
                        "display_name": "Jordan",
                        "headline": "Vice President of Marketing | B2B SaaS",
                    }
                )
                now_iso = datetime.now(timezone.utc).isoformat()
                # 1. Clean post
                db.upsert_raw_post(
                    {
                        "post_id": "7538590376757108736",
                        "content_hash": "h1",
                        "entity_id": "in:vp",
                        "post_url": "https://linkedin.com/posts/vp_activity-7538590376757108736",
                        "published_at": now_iso,
                        "scraped_at": now_iso,
                        "post_type": "original",
                        "author_name": "Jordan",
                        "author_profile_url": "https://linkedin.com/in/vp",
                        "author_headline": "Vice President of Marketing | B2B SaaS",
                        "full_text": "𝗔𝗜 𝗔𝗴𝗲𝗻𝘁𝘀 are reshaping B2B GTM workflows #AgenticAI #GTM " * 2,
                        "reactions": 50,
                        "comments": 5,
                        "reposts": 2,
                    }
                )
                # 2 & 3. Duplicate pure reposts
                for pid in ("7538590376757108737", "7538590376757108738"):
                    db.upsert_raw_post(
                        {
                            "post_id": pid,
                            "content_hash": f"h{pid}",
                            "entity_id": "in:vp",
                            "post_url": f"https://linkedin.com/posts/vp_activity-{pid}",
                            "published_at": now_iso,
                            "scraped_at": now_iso,
                            "post_type": "pure_repost",
                            "original_post_id": "999",
                            "full_text": "Shared viral post about B2B AI marketing strategy and execution. " * 2,
                        }
                    )
                # 4. Short text -> junk
                db.upsert_raw_post(
                    {
                        "post_id": "7538590376757108739",
                        "content_hash": "h4",
                        "entity_id": "in:vp",
                        "post_url": "https://linkedin.com/posts/vp_activity-7538590376757108739",
                        "published_at": now_iso,
                        "scraped_at": now_iso,
                        "post_type": "original",
                        "full_text": "Too short",
                    }
                )

                summary = run_export_silver(
                    db, root / "silver", root / "audits", logger, dedupe_pure_reposts=True
                )
                self.assertEqual(summary["clean_posts"], 2)
                self.assertEqual(summary["junk_posts"], 1)
                self.assertEqual(summary["skipped_pure_reposts"], 1)

                df = pd.read_csv(root / "silver" / "stage2_enrich_and_rank.csv", dtype={"post_id": str})
                self.assertEqual(list(df.columns), OUTPUT_COLUMNS)
                self.assertEqual(df.iloc[0]["author_seniority"], "VP/SVP")
                self.assertEqual(df.iloc[0]["author_icp_tier"], "Tier_1_Leader")
                self.assertIn("AI Agents", df.iloc[0]["full_text"])
                self.assertTrue((root / "silver" / "stage2_enrich_and_rank.parquet").exists())
                self.assertTrue((root / "silver" / "stage2_enrich_and_rank.json").exists())


if __name__ == "__main__":
    unittest.main()
