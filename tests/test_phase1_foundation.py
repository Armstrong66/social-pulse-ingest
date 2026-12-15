import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from pulse_ingest.adapters.base import FetchPageResult, NormalizedRawPost
from pulse_ingest.core.logging_utils import setup_logging
from pulse_ingest.core.snowflake import decode_snowflake_utc, resolve_published_at
from pulse_ingest.core.urls import compute_content_hash, extract_entity_id, normalize_nfkc
from pulse_ingest.pipelines.benchmark import run_benchmark
from pulse_ingest.pipelines.bootstrap import run_bootstrap
from pulse_ingest.storage.state_db import BronzeStateDB


class FakeAdapter:
    provider_name = "fake"

    def __init__(self, posts: list[NormalizedRawPost], configured: bool = True) -> None:
        self._posts = posts
        self._configured = configured

    def is_configured(self) -> bool:
        return self._configured

    def fetch_page(self, entity, cursor="", max_posts=20, bronze_dir=None, run_id=""):
        return FetchPageResult(
            provider=self.provider_name,
            entity_id=entity["entity_id"],
            posts=self._posts[:max_posts],
            credits_used=1.0,
        )


class Phase1FoundationTests(unittest.TestCase):
    def test_snowflake_decodes_real_linkedin_id_and_detects_drift(self):
        now = datetime(2026, 12, 15, tzinfo=timezone.utc)
        decoded = decode_snowflake_utc("7530655429077536768", now=now)
        self.assertIsNotNone(decoded)
        self.assertEqual(decoded.date().isoformat(), "2026-11-23")

        # 30-hour drift triggers anomaly note while keeping Snowflake UTC; 12h offset does not
        iso_ok, anomaly_ok = resolve_published_at(
            "7530655429077536768", "2026-11-24T03:36:07+00:00", now=now
        )
        self.assertIsNone(anomaly_ok)
        iso, anomaly = resolve_published_at(
            "7530655429077536768", "2026-11-25T03:36:07+00:00", now=now
        )
        self.assertTrue(iso.startswith("2026-11-23T15:36:07"))
        self.assertIsNotNone(anomaly)
        self.assertIn("drift=", anomaly)

        # Out-of-bounds / invalid IDs return None safely
        self.assertIsNone(decode_snowflake_utc("12345", now=now))
        self.assertIsNone(decode_snowflake_utc("not-an-id", now=now))

    def test_nfkc_folds_fancy_unicode_and_extracts_entity_id(self):
        self.assertEqual(normalize_nfkc("𝗔𝗜 𝗔𝗴𝗲𝗻𝘁𝘀\u200b  in GTM"), "AI Agents in GTM")
        self.assertEqual(
            extract_entity_id("https://uk.linkedin.com/in/HenryHund/?trk=1"),
            "in:henryhund",
        )
        self.assertEqual(
            extract_entity_id("https://www.linkedin.com/company/clay-hq/posts/"),
            "company:clay-hq",
        )
        h1 = compute_content_hash("in:henryhund", "𝗔𝗜 𝗔𝗴𝗲𝗻𝘁𝘀")
        h2 = compute_content_hash("in:henryhund", "AI Agents")
        self.assertEqual(h1, h2)

    def test_bootstrap_populates_sqlite_wal_and_logs_drops(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            v1_json = root / "v1.json"
            v1_json.write_text(
                json.dumps(
                    [
                        {
                            "author_name": "Henry Hund",
                            "author_profile_url": "https://linkedin.com/in/henryhund",
                            "author_headline": "Founder @ Protocol",
                            "author_icp_tier": "Tier_1_Leader",
                        },
                        {
                            "author_name": "Missing Profile",
                            "author_profile_url": "",
                        },
                    ]
                ),
                encoding="utf-8",
            )
            yaml_path = root / "seeds.yaml"
            yaml_path.write_text(
                "entities:\n"
                "  - profile_url: 'https://linkedin.com/company/clay-hq'\n"
                "    entity_type: 'company'\n"
                "    display_name: 'Clay'\n",
                encoding="utf-8",
            )
            logger = setup_logging(verbose=False)
            with BronzeStateDB(root / "v2_state.sqlite") as db:
                mode = db.conn.execute("PRAGMA journal_mode;").fetchone()[0]
                self.assertEqual(mode.lower(), "wal")

                audit = run_bootstrap(db, v1_json, yaml_path, root / "audits", logger)
                self.assertEqual(audit.inserted, 2)
                self.assertEqual(audit.dropped["invalid_or_missing_profile_url"], 1)
                summary = db.get_status_summary()
                self.assertEqual(summary["seed_entities_total"], 2)

    def test_benchmark_audits_freshness_truncation_and_stores_platform_and_headline(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            logger = setup_logging(verbose=False)
            with BronzeStateDB(root / "v2_state.sqlite") as db:
                db.upsert_seed_entity(
                    {
                        "entity_id": "in:henryhund",
                        "entity_type": "person",
                        "profile_url": "https://linkedin.com/in/henryhund",
                        "display_name": "Henry Hund",
                    }
                )
                # Use a fresh ID near current time (2026-12-15)
                fresh_ts_ms = int(datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc).timestamp() * 1000)
                fresh_id = str(fresh_ts_ms << 22)
                posts = [
                    NormalizedRawPost(
                        post_id=fresh_id,
                        post_url=f"https://linkedin.com/posts/henryhund_activity-{fresh_id}",
                        entity_id="in:henryhund",
                        platform="linkedin",
                        author_name="Henry Hund",
                        author_profile_url="https://linkedin.com/in/henryhund",
                        author_headline="Founder @ Protocol",
                        full_text="Agentic AI systems for B2B GTM teams.",
                        reactions=100,
                    )
                ]
                results = run_benchmark(
                    db,
                    ["datamagnet", "rapidapi"],
                    sample_size=5,
                    max_posts=10,
                    bronze_dir=root / "bronze",
                    audit_dir=root / "audits",
                    logger=logger,
                    adapters_override={
                        "datamagnet": FakeAdapter(posts, configured=True),
                        "rapidapi": FakeAdapter([], configured=False),
                    },
                )
                self.assertEqual(results[0]["provider"], "datamagnet")
                self.assertEqual(results[0]["status"], "PASS")
                self.assertEqual(results[1]["status"], "SKIPPED_NO_KEY")

                row = db.conn.execute(
                    "SELECT platform, author_headline FROM raw_posts WHERE post_id = ?",
                    (fresh_id,),
                ).fetchone()
                self.assertEqual(row["platform"], "linkedin")
                self.assertEqual(row["author_headline"], "Founder @ Protocol")

                audit_files = list((root / "audits").glob("*_datamagnet.json"))
                self.assertEqual(len(audit_files), 1)
                audit_data = json.loads(audit_files[0].read_text(encoding="utf-8"))
                self.assertEqual(audit_data["per_seed"]["in:henryhund"]["fetched"], 1)
                self.assertEqual(audit_data["per_seed"]["in:henryhund"]["inserted"], 1)

    def test_datamagnet_adapter_parses_real_message_array_and_urn_ids(self):
        from pulse_ingest.adapters.datamagnet import DatamagnetAdapter

        adapter = DatamagnetAdapter(api_key="test-dm-key")
        sample_payload = {
            "credit_used": 1,
            "cursor": "next-page-token",
            "status": "success",
            "message": [
                {
                    "url": "https://www.linkedin.com/feed/update/urn:li:activity:7538590376757108736",
                    "urn": "urn:li:activity:7538590376757108736",
                    "created_at": "2026-12-15T13:06:46.055Z",
                    "is_repost": False,
                    "text": "Enterprise AI agents in finance workflows.",
                    "comments": 12,
                    "shares": 3,
                    "reactions": [{"count": 11, "reaction_type": "LIKE"}, {"count": 2, "reaction_type": "PRAISE"}],
                    "author": {
                        "name": "AI for Strategy",
                        "url": "https://www.linkedin.com/company/ai-for-strategy",
                    },
                }
            ],
        }
        entity = {
            "entity_id": "company:ai-for-strategy",
            "entity_type": "company",
            "profile_url": "https://linkedin.com/company/ai-for-strategy",
            "display_name": "AI for Strategy",
            "headline": "AI strategy",
        }
        with tempfile.TemporaryDirectory() as tmp:
            adapter._post = lambda endpoint, payload: sample_payload  # type: ignore[method-assign]
            res = adapter.fetch_page(entity, bronze_dir=Path(tmp), run_id="r1")

        self.assertEqual(res.error, "")
        self.assertEqual(res.credits_used, 1.0)
        self.assertEqual(res.next_cursor, "next-page-token")
        self.assertEqual(len(res.posts), 1)
        self.assertEqual(res.posts[0].post_id, "7538590376757108736")
        self.assertEqual(res.posts[0].reactions, 13)
        self.assertEqual(res.posts[0].reposts, 3)

    def test_rapidapi_adapter_supports_realtime_and_fresh_hosts(self):
        from pulse_ingest.adapters.rapidapi_fresh import RapidAPIFreshAdapter, _extract_slug

        self.assertEqual(_extract_slug("https://linkedin.com/in/henryhund/"), "henryhund")
        self.assertEqual(_extract_slug("https://linkedin.com/company/clay-hq"), "clay-hq")

        rt = RapidAPIFreshAdapter(
            api_key="test-key", host="real-time-linkedin-scraper.p.rapidapi.com"
        )
        self.assertEqual(rt.profile_endpoint, "/profile-posts")
        self.assertEqual(rt.company_endpoint, "/company-posts")
        self.assertEqual(rt.param_mode, "username")

        fresh = RapidAPIFreshAdapter(
            api_key="test-key", host="fresh-linkedin-profile-data.p.rapidapi.com"
        )
        self.assertEqual(fresh.profile_endpoint, "/get-profile-posts")
        self.assertEqual(fresh.company_endpoint, "/get-company-posts")
        self.assertEqual(fresh.param_mode, "url")


if __name__ == "__main__":
    unittest.main()
