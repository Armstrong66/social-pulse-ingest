import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from pulse_ingest.adapters.brightdata import BrightDataPostsAdapter
from pulse_ingest.core.logging_utils import setup_logging
from pulse_ingest.core.router import ProviderRouter
from pulse_ingest.pipelines.export_silver import run_export_silver
from pulse_ingest.storage.state_db import BronzeStateDB


class MultiBranchRedFlagTests(unittest.TestCase):
    def test_monotonic_upsert_prevents_zero_overwrite_across_vendors(self):
        with tempfile.TemporaryDirectory() as tmp:
            with BronzeStateDB(Path(tmp) / "v2.sqlite") as db:
                db.upsert_seed_entity(
                    {
                        "entity_id": "in:vp",
                        "entity_type": "person",
                        "profile_url": "https://linkedin.com/in/vp",
                    }
                )
                now_iso = datetime.now(timezone.utc).isoformat()
                db.upsert_raw_post(
                    {
                        "post_id": "7538590376757108736",
                        "content_hash": "h1",
                        "entity_id": "in:vp",
                        "post_url": "https://linkedin.com/posts/vp_activity-7538590376757108736",
                        "scraped_at": now_iso,
                        "author_headline": "VP of GTM",
                        "full_text": "Bright Data post body " * 5,
                        "reactions": 120,
                        "reposts": 42,
                        "source_vendor": "brightdata_posts",
                        "provider_branch": "sustainable",
                    }
                )
                # Second vendor returns degraded 0 reactions/reposts and empty headline
                db.upsert_raw_post(
                    {
                        "post_id": "7538590376757108736",
                        "content_hash": "h1",
                        "entity_id": "in:vp",
                        "post_url": "https://linkedin.com/posts/vp_activity-7538590376757108736",
                        "scraped_at": now_iso,
                        "author_headline": "",
                        "full_text": "Bright Data post body " * 5,
                        "reactions": 0,
                        "reposts": 0,
                        "source_vendor": "apify",
                        "provider_branch": "sustainable",
                    }
                )
                row = db.conn.execute(
                    "SELECT reactions, reposts, author_headline, first_seen_vendor, last_updated_vendor "
                    "FROM raw_posts WHERE post_id = '7538590376757108736'"
                ).fetchone()
                self.assertEqual(row["reactions"], 120)
                self.assertEqual(row["reposts"], 42)
                self.assertEqual(row["author_headline"], "VP of GTM")
                self.assertEqual(row["first_seen_vendor"], "brightdata_posts")
                self.assertEqual(row["last_updated_vendor"], "apify")

    def test_brightdata_isolates_poison_pill_errors_and_maps_out_of_order_urls(self):
        adapter = BrightDataPostsAdapter(api_key="test-bd-key")
        entities_by_id = {
            "in:alice": {"entity_id": "in:alice", "profile_url": "https://linkedin.com/in/alice", "display_name": "Alice"},
            "in:bob": {"entity_id": "in:bob", "profile_url": "https://linkedin.com/in/bob", "display_name": "Bob"},
        }
        raw_items = [
            {"input": {"url": "https://www.linkedin.com/in/bob/"}, "error": "404 Profile not found"},
            {
                "input": {"url": "https://uk.linkedin.com/in/Alice/?trk=1"},
                "user_url": "https://www.linkedin.com/in/alice/",
                "url": "https://www.linkedin.com/posts/alice_activity-7538590376757108736",
                "post_text": "Scaling agentic AI workflows in B2B marketing.",
                "user_title": "CMO at Acme",
                "num_likes": 88,
                "num_comments": 12,
                "num_shares": 7,
            },
        ]
        posts, failed = adapter._parse_items(raw_items, entities_by_id)
        self.assertEqual(len(failed), 1)
        self.assertEqual(failed[0]["entity_id"], "in:bob")
        self.assertEqual(len(posts), 1)
        self.assertEqual(posts[0].entity_id, "in:alice")
        self.assertEqual(posts[0].reactions, 88)

    def test_provider_router_enforces_monthly_and_lifetime_caps(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg_path = root / "providers.yaml"
            cfg_path.write_text(
                """
default_mode: "sustainable_only"
routing:
  post_harvest_order: [brightdata_posts, datamagnet_activity]
providers:
  brightdata_posts:
    adapter: "pulse_ingest.adapters.brightdata:BrightDataPostsAdapter"
    branch: "sustainable"
    enabled: true
    monthly_credit_cap: 100
  datamagnet_activity:
    adapter: "pulse_ingest.adapters.datamagnet:DatamagnetAdapter"
    branch: "burst"
    enabled: true
    lifetime_credit_cap: 10
""",
                encoding="utf-8",
            )
            router = ProviderRouter(cfg_path)
            with BronzeStateDB(root / "v2.sqlite") as db:
                db.record_vendor_usage("brightdata_posts", "sustainable", credits_used=100.0)
                db.record_vendor_usage("datamagnet_activity", "burst", credits_used=5.0)
                # Both caps checked: brightdata_posts exhausted (100>=100), datamagnet_activity still has 5/10
                import os
                old_bd, old_dm = os.environ.get("BRIGHTDATA_API_KEY"), os.environ.get("DATAMAGNET_API_KEY")
                os.environ["BRIGHTDATA_API_KEY"] = "bd-key"
                os.environ["DATAMAGNET_API_KEY"] = "dm-key"
                try:
                    sus = router.get_eligible_harvesters(db, branch_filter="sustainable")
                    all_b = router.get_eligible_harvesters(db, branch_filter="all")
                finally:
                    if old_bd is None: os.environ.pop("BRIGHTDATA_API_KEY", None)
                    else: os.environ["BRIGHTDATA_API_KEY"] = old_bd
                    if old_dm is None: os.environ.pop("DATAMAGNET_API_KEY", None)
                    else: os.environ["DATAMAGNET_API_KEY"] = old_dm

                self.assertEqual(sus, [])
                self.assertEqual([cfg.name for cfg, _ in all_b], ["datamagnet_activity"])

    def test_snowball_promotes_authors_referenced_by_multiple_seeds_at_zero_cost(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            logger = setup_logging(verbose=False)
            with BronzeStateDB(root / "v2.sqlite") as db:
                for sid in ("in:seed1", "in:seed2"):
                    db.upsert_seed_entity(
                        {"entity_id": sid, "entity_type": "person", "profile_url": f"https://linkedin.com/{sid.replace(':', '/')}"}
                    )
                now_iso = datetime.now(timezone.utc).isoformat()
                # Both seed1 and seed2 repost/mention target_leader; only seed1 mentions one_off
                db.upsert_raw_post(
                    {
                        "post_id": "1",
                        "content_hash": "h1",
                        "entity_id": "in:seed1",
                        "post_url": "https://linkedin.com/posts/s1_activity-1",
                        "scraped_at": now_iso,
                        "original_author_url": "https://linkedin.com/in/target-leader",
                        "full_text": "Great insight from https://www.linkedin.com/in/one-off on AI marketing. " * 2,
                        "source_vendor": "apify",
                        "provider_branch": "sustainable",
                    }
                )
                db.upsert_raw_post(
                    {
                        "post_id": "2",
                        "content_hash": "h2",
                        "entity_id": "in:seed2",
                        "post_url": "https://linkedin.com/posts/s2_activity-2",
                        "scraped_at": now_iso,
                        "original_author_url": "https://www.linkedin.com/in/target-leader/",
                        "full_text": "Sharing this post on agentic GTM workflows. " * 2,
                        "source_vendor": "brightdata_posts",
                        "provider_branch": "sustainable",
                    }
                )
                res = db.snowball_seeds_from_posts(min_refs=2)
                self.assertEqual(res["promoted_seeds"], 1)
                active_ids = {s["entity_id"] for s in db.list_active_seeds()}
                self.assertIn("in:target-leader", active_ids)
                self.assertNotIn("in:one-off", active_ids)

                summary = run_export_silver(db, root / "silver", root / "audits", logger)
                attr_path = Path(summary["paths"]["attribution_report"])
                self.assertTrue(attr_path.exists())
                attr = json.loads(attr_path.read_text(encoding="utf-8"))
                self.assertIn("apify", attr["by_vendor"])
                self.assertIn("brightdata_posts", attr["by_vendor"])

    def test_list_active_seeds_filters_by_entity_type_and_only_unscraped(self):
        with tempfile.TemporaryDirectory() as tmp:
            with BronzeStateDB(Path(tmp) / "v2.sqlite") as db:
                db.upsert_seed_entity(
                    {"entity_id": "in:scraped", "entity_type": "person", "profile_url": "https://linkedin.com/in/scraped"}
                )
                db.update_seed_watermark("in:scraped", had_new_posts=True)
                db.upsert_seed_entity(
                    {"entity_id": "in:fresh", "entity_type": "person", "profile_url": "https://linkedin.com/in/fresh"}
                )
                db.upsert_seed_entity(
                    {"entity_id": "company:clay-hq", "entity_type": "company", "profile_url": "https://linkedin.com/company/clay-hq"}
                )

                unscraped_persons = db.list_active_seeds(entity_type="person", only_unscraped=True)
                self.assertEqual([s["entity_id"] for s in unscraped_persons], ["in:fresh"])
                companies = db.list_active_seeds(entity_type="company")
                self.assertEqual([s["entity_id"] for s in companies], ["company:clay-hq"])

    def test_deactivate_seed_excludes_from_active_seeds(self):
        with tempfile.TemporaryDirectory() as tmp:
            with BronzeStateDB(Path(tmp) / "v2.sqlite") as db:
                db.upsert_seed_entity(
                    {"entity_id": "in:dead", "entity_type": "person", "profile_url": "https://linkedin.com/in/dead"}
                )
                db.upsert_seed_entity(
                    {"entity_id": "in:alive", "entity_type": "person", "profile_url": "https://linkedin.com/in/alive"}
                )
                db.deactivate_seed("in:dead", reason="dead_404")
                active_ids = [s["entity_id"] for s in db.list_active_seeds()]
                self.assertEqual(active_ids, ["in:alive"])
                summary = db.get_status_summary()
                self.assertEqual(summary["seed_entities_total"], 2)
                self.assertEqual(summary["seed_entities_active"], 1)

    def test_recover_pending_snapshots_ingests_and_clears(self):
        import logging

        from pulse_ingest.adapters.base import NormalizedRawPost
        from pulse_ingest.adapters.brightdata import BatchFetchResult, BrightDataPostsAdapter
        from pulse_ingest.pipelines.harvest import _record_pending_snapshot, recover_pending_snapshots

        class FakeRecoverAdapter(BrightDataPostsAdapter):
            def __init__(self):
                super().__init__(api_key="test_key")

            def fetch_snapshot(self, snapshot_id, entities_by_id=None, *, bronze_dir=None, run_id=""):
                return BatchFetchResult(
                    provider="brightdata_posts",
                    branch="sustainable",
                    posts=[
                        NormalizedRawPost(
                            post_id="7539999999999999999",
                            post_url="https://www.linkedin.com/posts/alice_ai-activity-7539999999999999999-xxxx",
                            entity_id="in:alice",
                            api_published_at="2026-12-16T12:00:00Z",
                            full_text="Recovered post from slow snapshot.",
                            author_name="Alice",
                        )
                    ],
                    failed_entities=[
                        {"entity_id": "in:dead-user", "url": "https://linkedin.com/in/dead-user", "error": "The navigation resulted in a dead page (404 status code)"}
                    ],
                    credits_used=1.0,
                    raw_json_path="outputs/bronze/fake.json",
                )

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bronze_dir = root / "bronze"
            audit_dir = root / "audits"
            logger = logging.getLogger("test_recover")
            with BronzeStateDB(root / "v2.sqlite") as db:
                db.upsert_seed_entity(
                    {"entity_id": "in:alice", "entity_type": "person", "profile_url": "https://linkedin.com/in/alice"}
                )
                db.upsert_seed_entity(
                    {"entity_id": "in:dead-user", "entity_type": "person", "profile_url": "https://linkedin.com/in/dead-user"}
                )
                pending_file = _record_pending_snapshot(
                    bronze_dir,
                    snapshot_id="sd_test_recover",
                    run_id="harvest_test",
                    entity_ids=["in:alice", "in:dead-user"],
                )
                audit = recover_pending_snapshots(
                    db, bronze_dir, audit_dir, logger, adapter_override=FakeRecoverAdapter()
                )
                self.assertEqual(audit.fetched, 1)
                self.assertEqual(audit.inserted, 1)
                self.assertEqual(json.loads(pending_file.read_text(encoding="utf-8")), [])
                self.assertEqual([s["entity_id"] for s in db.list_active_seeds()], ["in:alice"])

    def test_save_raw_bronze_json_bounds_long_entity_ids_and_excludes_post_url_seeds(self):
        from pulse_ingest.adapters.base import save_raw_bronze_json

        with tempfile.TemporaryDirectory() as tmp:
            bronze_dir = Path(tmp) / "bronze"
            long_id = "https://linkedin.com/posts/yotam-eliraz-977b0450_" + ("a" * 240)
            saved = Path(save_raw_bronze_json(bronze_dir, "apify", "run1", long_id, {"ok": True}))
            self.assertTrue(saved.exists())
            self.assertLess(len(saved.name), 90)

            with BronzeStateDB(bronze_dir / "v2.sqlite") as db:
                db.upsert_raw_post(
                    {
                        "post_id": "7532499359603519488",
                        "content_hash": "abc",
                        "entity_id": long_id,
                        "post_url": long_id,
                        "scraped_at": "2026-12-16T20:00:00Z",
                        "full_text": "Post body",
                    }
                )
                self.assertEqual(db.list_active_seeds(), [])

    def test_harvest_quota_exhaustion_fails_over_cleanly_in_auto_mode(self):
        import logging
        from pulse_ingest.adapters.base import FetchPageResult, NormalizedRawPost
        from pulse_ingest.pipelines.harvest import run_harvest

        class QuotaFailAdapter:
            provider_name = "datamagnet"
            branch = "burst"

            def is_configured(self) -> bool:
                return True

            def fetch_page(self, entity, cursor="", max_posts=20, bronze_dir=None, run_id=""):
                return FetchPageResult(
                    provider="datamagnet",
                    entity_id=entity["entity_id"],
                    posts=[],
                    error="Client error '402 Payment Required': monthly quota exceeded",
                )

        class FallbackApifyAdapter:
            provider_name = "apify"
            branch = "sustainable"

            def is_configured(self) -> bool:
                return True

            def fetch_page(self, entity, cursor="", max_posts=20, bronze_dir=None, run_id=""):
                return FetchPageResult(
                    provider="apify",
                    entity_id=entity["entity_id"],
                    posts=[
                        NormalizedRawPost(
                            post_id="7539888888888888888",
                            post_url="https://www.linkedin.com/posts/acme_ai-activity-7539888888888888888-xxxx",
                            entity_id=entity["entity_id"],
                            api_published_at="2026-12-16T12:00:00Z",
                            full_text="Fallback apify post after datamagnet quota hit.",
                        )
                    ],
                    credits_used=1.0,
                )

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            logger = logging.getLogger("test_quota_failover")
            with BronzeStateDB(root / "v2.sqlite") as db:
                db.upsert_seed_entity(
                    {"entity_id": "company:acme1", "entity_type": "company", "profile_url": "https://linkedin.com/company/acme1"}
                )
                db.upsert_seed_entity(
                    {"entity_id": "company:acme2", "entity_type": "company", "profile_url": "https://linkedin.com/company/acme2"}
                )
                audit = run_harvest(
                    db,
                    provider="auto",
                    branch="all",
                    mode="backfill",
                    snowball=False,
                    bronze_dir=root / "bronze",
                    audit_dir=root / "audits",
                    logger=logger,
                    adapters_override={"datamagnet": QuotaFailAdapter(), "apify": FallbackApifyAdapter()},
                )
                # First seed hit 402 on datamagnet -> marked exhausted; second seed automatically used apify
                self.assertEqual(audit.fetched, 1)
                self.assertEqual(audit.inserted, 1)
                self.assertEqual(audit.dropped.get("provider_error"), 1)

    def test_serper_xray_adapter_parses_organic_results(self):
        from pulse_ingest.adapters.serpapi_xray import SerperXrayAdapter

        adapter = SerperXrayAdapter(api_key="test_serper_key")
        adapter._fetch_page = lambda client, query, page: {
            "organic_results": [
                {
                    "link": "https://www.linkedin.com/in/jane-doe",
                    "title": "Jane Doe - VP Marketing",
                    "snippet": "Scaling B2B AI.",
                },
                {
                    "link": "https://www.linkedin.com/company/acme-ai",
                    "title": "Acme AI | LinkedIn",
                    "snippet": "Agentic AI platform.",
                },
            ]
        }
        seeds, calls = adapter.discover_seeds(queries=("test query",), pages=1)
        self.assertEqual(calls, 1)
        self.assertEqual([s["entity_id"] for s in seeds], ["in:jane-doe", "company:acme-ai"])
        self.assertEqual(seeds[0]["provider_branch"], "burst")
        self.assertEqual(seeds[0]["source_vendor"], "serper_xray")

    def test_burst_crustdata_and_linkedin_post_enrich_stay_isolated_and_commit(self):
        import logging
        from pulse_ingest.adapters.base import NormalizedRawPost
        from pulse_ingest.adapters.crustdata import CrustdataPostAdapter
        from pulse_ingest.adapters.linkedin_scraper_api import LinkedInScraperApiAdapter
        from pulse_ingest.pipelines.burst import run_crustdata_burst, run_linkedin_post_enrich_burst

        class FakeCrustdata(CrustdataPostAdapter):
            def __init__(self):
                super().__init__(api_key="test_crust")

            def fetch_keyword_posts(self, keyword, *, limit=20, page=1, bronze_dir=None, run_id=""):
                return (
                    [
                        NormalizedRawPost(
                            post_id="7539777777777777777",
                            post_url="https://www.linkedin.com/posts/bob_ai-activity-7539777777777777777-xxxx",
                            entity_id="in:bob",
                            api_published_at="2026-12-16T10:00:00Z",
                            full_text="Crustdata burst post.",
                            author_name="Bob",
                            author_profile_url="https://www.linkedin.com/in/bob",
                        )
                    ],
                    "bronze/crust.json",
                )

        class FakeLSA(LinkedInScraperApiAdapter):
            def __init__(self):
                super().__init__(api_key="test_lsa")

            def fetch_post(self, post_url, *, bronze_dir=None, run_id=""):
                return (
                    NormalizedRawPost(
                        post_id="7539666666666666666",
                        post_url=post_url,
                        entity_id="in:carol",
                        api_published_at="2026-12-16T11:00:00Z",
                        full_text="Enriched dormant /posts/ URL.",
                        author_name="Carol",
                        author_profile_url="https://www.linkedin.com/in/carol",
                    ),
                    "bronze/lsa.json",
                )

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            logger = logging.getLogger("test_burst")
            with BronzeStateDB(root / "v2.sqlite") as db:
                c_audit = run_crustdata_burst(
                    db,
                    keywords=("AI agents",),
                    bronze_dir=root / "bronze",
                    audit_dir=root / "audits",
                    logger=logger,
                    adapter_override=FakeCrustdata(),
                )
                self.assertEqual(c_audit.inserted, 1)

                dormant_url = "https://linkedin.com/posts/carol_ai-activity-7539666666666666666-abcd"
                db.upsert_seed_entity(
                    {
                        "entity_id": dormant_url,
                        "entity_type": "person",
                        "profile_url": dormant_url,
                        "status": "invalid_post_url",
                        "source": "v1_bootstrap",
                    }
                )
                l_audit = run_linkedin_post_enrich_burst(
                    db,
                    limit=5,
                    bronze_dir=root / "bronze",
                    audit_dir=root / "audits",
                    logger=logger,
                    adapter_override=FakeLSA(),
                )
                self.assertEqual(l_audit.inserted, 1)
                active_ids = {s["entity_id"] for s in db.list_active_seeds()}
                self.assertIn("in:bob", active_ids)
                self.assertIn("in:carol", active_ids)

    def test_format_http_error_redacts_secrets_and_flags_auth_or_config_error(self):
        import httpx
        from pulse_ingest.adapters.base import format_http_error, is_auth_or_config_error

        req = httpx.Request("GET", "https://api.example.com/post?url=x&api_key=secret_123")
        resp = httpx.Response(401, request=req, text='{"error": "invalid api key"}')
        exc = httpx.HTTPStatusError("401 Unauthorized", request=req, response=resp)
        msg = format_http_error(exc)
        self.assertNotIn("secret_123", msg)
        self.assertIn("<REDACTED>", msg)
        self.assertIn("invalid api key", msg)
        self.assertTrue(is_auth_or_config_error(msg))

    def test_is_quota_error_ignores_digits_inside_post_ids(self):
        from pulse_ingest.adapters.base import is_quota_error

        self.assertFalse(
            is_quota_error("HTTP 404 for https://api.example.com/post?url=ugcpost-7444612930978918402: item_not_found")
        )
        self.assertTrue(is_quota_error("HTTP 402 for https://api.example.com/post: payment required"))
        self.assertTrue(is_quota_error("Client error '429 Too Many Requests'"))

    def test_xray_cursors_advance_pages_across_runs(self):
        from pulse_ingest.adapters.serpapi_xray import SerperXrayAdapter

        with tempfile.TemporaryDirectory() as tmp:
            with BronzeStateDB(Path(tmp) / "v2.sqlite") as db:
                seen_pages: list[int] = []
                adapter = SerperXrayAdapter(api_key="test_serper")

                def fake_fetch(client, query, page):
                    seen_pages.append(page)
                    return {"organic_results": []}

                adapter._fetch_page = fake_fetch
                adapter.discover_seeds(
                    queries=("q1",),
                    pages=2,
                    start_page_fn=lambda q: db.get_xray_next_page(adapter.provider_name, q),
                    on_page=lambda _s, _c, q, p: db.set_xray_next_page(adapter.provider_name, q, p + 1),
                )
                # Second run starts at page 2 (since empty page 1 returned early -> next_page=2)
                db.set_xray_next_page(adapter.provider_name, "q1", 3)
                adapter.discover_seeds(
                    queries=("q1",),
                    pages=2,
                    start_page_fn=lambda q: db.get_xray_next_page(adapter.provider_name, q),
                )
                self.assertEqual(seen_pages, [1, 3])

    def test_brightdata_fetch_batch_skips_empty_url_without_triggering_400(self):
        from pulse_ingest.adapters.brightdata import BrightDataPostsAdapter

        adapter = BrightDataPostsAdapter(api_key="bd_test")
        triggered_inputs: list[list[dict]] = []
        adapter._trigger_snapshot = lambda client, inputs: (triggered_inputs.append(inputs) or "sd_1")
        adapter._poll_and_download = lambda client, sid: []

        res = adapter.fetch_batch(
            [
                {"entity_id": "in:blank", "entity_type": "person", "profile_url": ""},
                {"entity_id": "in:valid", "entity_type": "person", "profile_url": "https://linkedin.com/in/valid"},
            ]
        )
        self.assertEqual(len(triggered_inputs[0]), 1)
        self.assertEqual(triggered_inputs[0][0]["url"], "https://linkedin.com/in/valid")
        self.assertEqual(res.failed_entities[0]["error"], "missing_or_invalid_profile_url")

    def test_snowball_extracts_post_url_author_slug_and_avoids_company_collision(self):
        with tempfile.TemporaryDirectory() as tmp:
            with BronzeStateDB(Path(tmp) / "v2.sqlite") as db:
                for sid in ("in:seed1", "in:seed2"):
                    db.upsert_seed_entity(
                        {"entity_id": sid, "entity_type": "person", "profile_url": f"https://linkedin.com/in/{sid.split(':')[1]}"}
                    )
                    db.upsert_raw_post(
                        {
                            "post_id": f"753900000000000000{sid[-1]}",
                            "content_hash": f"h_{sid}",
                            "entity_id": sid,
                            "post_url": f"https://www.linkedin.com/posts/new-leader_ai-activity-753900000000000000{sid[-1]}-abcd",
                            "scraped_at": "2026-12-17T00:00:00Z",
                            "full_text": "Reposted from new-leader",
                        }
                    )
                res = db.snowball_seeds_from_posts(min_refs=2)
                self.assertEqual(res["promoted_seeds"], 1)
                self.assertIn("in:new-leader", {s["entity_id"] for s in db.list_active_seeds()})

    def test_export_silver_filters_non_english_by_default_and_counts_domain_relevance(self):
        import logging
        from pulse_ingest.pipelines.export_silver import run_export_silver

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            logger = logging.getLogger("test_silver_hygiene")
            with BronzeStateDB(root / "v2.sqlite") as db:
                db.upsert_seed_entity(
                    {"entity_id": "in:alice", "entity_type": "person", "profile_url": "https://linkedin.com/in/alice"}
                )
                db.upsert_raw_post(
                    {
                        "post_id": "7539111111111111111",
                        "content_hash": "h1",
                        "entity_id": "in:alice",
                        "post_url": "https://linkedin.com/posts/alice_1",
                        "scraped_at": "2026-12-17T00:00:00Z",
                        "full_text": "We scaled B2B GTM and agentic AI automation across enterprise revenue teams this quarter.",
                    }
                )
                db.upsert_raw_post(
                    {
                        "post_id": "7539222222222222222",
                        "content_hash": "h2",
                        "entity_id": "in:alice",
                        "post_url": "https://linkedin.com/posts/alice_2",
                        "scraped_at": "2026-12-17T00:00:00Z",
                        "full_text": "Morning coffee and a quiet walk in the park before starting the weekend with family and friends.",
                    }
                )
                db.upsert_raw_post(
                    {
                        "post_id": "7539333333333333333",
                        "content_hash": "h3",
                        "entity_id": "in:alice",
                        "post_url": "https://linkedin.com/posts/alice_3",
                        "scraped_at": "2026-12-17T00:00:00Z",
                        "full_text": "La inteligencia artificial para empresas en el mercado actual es una herramienta con una gran oportunidad.",
                    }
                )
                summary = run_export_silver(db, root / "silver", root / "audits", logger)
                self.assertEqual(summary["clean_posts"], 2)
                self.assertEqual(summary["domain_relevant_posts"], 1)
                self.assertEqual(summary["off_domain_posts"], 1)
                self.assertEqual(summary["junk_posts"], 1)

    def test_iter_posts_for_silver_streams_chunks_and_polars_threshold_falls_back_cleanly(self):
        import logging
        from pulse_ingest.pipelines.export_silver import run_export_silver

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            logger = logging.getLogger("test_streaming_polars")
            with BronzeStateDB(root / "v2.sqlite") as db:
                db.upsert_seed_entity(
                    {"entity_id": "in:alice", "entity_type": "person", "profile_url": "https://linkedin.com/in/alice"}
                )
                for idx in range(5):
                    db.upsert_raw_post(
                        {
                            "post_id": f"753911111111111111{idx}",
                            "content_hash": f"hc_{idx}",
                            "entity_id": "in:alice",
                            "post_url": f"https://linkedin.com/posts/alice_{idx}",
                            "scraped_at": "2026-12-17T00:00:00Z",
                            "full_text": f"Scaling enterprise B2B GTM and agentic AI workflows step {idx} cleanly.",
                            "reactions": idx * 5,
                        }
                    )
                chunks = list(db.iter_posts_for_silver(chunk_size=2))
                self.assertEqual([len(c) for c in chunks], [2, 2, 1])
                summary = run_export_silver(
                    db,
                    root / "silver",
                    root / "audits",
                    logger,
                    engine="auto",
                    polars_threshold=3,
                    chunk_size=2,
                )
                self.assertEqual(summary["clean_posts"], 5)
                self.assertIn(summary["export_engine"], {"pandas", "polars"})

    def test_short_text_rescues_high_engagement_posts_but_keeps_stub_titles_in_junk(self):
        from pulse_ingest.core.hygiene import evaluate_junk_reason

        self.assertIsNone(
            evaluate_junk_reason("Legacy SaaS trying to be AI native.", "", "original", reactions=25)
        )
        self.assertIsNone(
            evaluate_junk_reason("Short core body text here.", "Short added thoughts here too for context.", "repost_with_thoughts")
        )
        self.assertEqual(
            evaluate_junk_reason("Simon Sinek’s Post", "", "pure_repost", reactions=10915),
            "short_text",
        )

    def test_export_silver_merges_and_dedups_existing_silver_without_overwriting(self):
        import logging
        import pandas as pd
        from pulse_ingest.pipelines.export_silver import run_export_silver

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            silver_dir = root / "silver"
            logger = logging.getLogger("test_silver_merge")
            with BronzeStateDB(root / "db1.sqlite") as db1:
                db1.upsert_seed_entity(
                    {"entity_id": "in:alice", "entity_type": "person", "profile_url": "https://linkedin.com/in/alice"}
                )
                db1.upsert_raw_post(
                    {
                        "post_id": "7539111111111111111",
                        "content_hash": "h1",
                        "entity_id": "in:alice",
                        "post_url": "https://linkedin.com/posts/alice_1",
                        "scraped_at": "2026-12-17T00:00:00Z",
                        "full_text": "Historical Silver post from an earlier batch or external dataset.",
                    }
                )
                run_export_silver(db1, silver_dir, root / "audits", logger)

            with BronzeStateDB(root / "db2.sqlite") as db2:
                db2.upsert_seed_entity(
                    {"entity_id": "in:bob", "entity_type": "person", "profile_url": "https://linkedin.com/in/bob"}
                )
                db2.upsert_raw_post(
                    {
                        "post_id": "7539222222222222222",
                        "content_hash": "h2",
                        "entity_id": "in:bob",
                        "post_url": "https://linkedin.com/posts/bob_2",
                        "scraped_at": "2026-12-17T01:00:00Z",
                        "full_text": "New Silver post from a second database that should append and dedup.",
                    }
                )
                summary = run_export_silver(db2, silver_dir, root / "audits", logger)
                self.assertEqual(summary["clean_posts"], 2)
                merged_df = pd.read_parquet(silver_dir / "stage2_enrich_and_rank.parquet")
                self.assertEqual(set(merged_df["post_id"].astype(str)), {"7539111111111111111", "7539222222222222222"})


if __name__ == "__main__":
    unittest.main()
