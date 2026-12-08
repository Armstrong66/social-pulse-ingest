import csv
import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from record_utils import canonical_url, extract_post_id, merge_records_by_url


class CanonicalUrlTests(unittest.TestCase):
    def test_removes_tracking_query_trailing_slash_and_www(self):
        self.assertEqual(
            canonical_url("https://www.linkedin.com/posts/example/?trk=share"),
            "https://linkedin.com/posts/example",
        )

    def test_normalizes_country_subdomains_and_path_case(self):
        self.assertEqual(
            canonical_url("https://uk.linkedin.com/posts/Example_Activity-123/"),
            "https://linkedin.com/posts/example_activity-123",
        )

    def test_extracts_ugcpost_and_share_ids(self):
        self.assertEqual(
            extract_post_id("https://linkedin.com/posts/user_ugcPost-9876543210987654321"),
            "9876543210987654321",
        )
        self.assertEqual(
            extract_post_id("https://linkedin.com/posts/user_share-1234567890"),
            "1234567890",
        )


class MergeRecordsTests(unittest.TestCase):
    def test_appends_unique_rows_and_flags_duplicates(self):
        existing = [
            {"url": "https://www.linkedin.com/posts/one?trk=share", "value": "old"}
        ]
        incoming = [
            {"url": "https://linkedin.com/posts/one/", "value": "refreshed"},
            {"url": "https://linkedin.com/posts/two", "value": "new"},
            {"url": "https://www.linkedin.com/posts/two?tracking=1", "value": "again"},
        ]

        merged, stats = merge_records_by_url(existing, incoming)

        self.assertEqual(len(merged), 2)
        self.assertEqual(merged[0]["value"], "refreshed")
        self.assertEqual(merged[1]["value"], "again")
        self.assertEqual(stats["duplicate_incoming"], 1)
        self.assertEqual(stats["overlap_existing"], 1)

    def test_candidate_duplicates_accumulate_search_provenance(self):
        existing = [
            {
                "url": "https://linkedin.com/posts/one",
                "search_query": "AI marketing",
                "search_window": "qdr:m",
            }
        ]
        incoming = [
            {
                "url": "https://www.linkedin.com/posts/one?trk=share",
                "search_query": "agentic GTM",
                "search_window": "qdr:y",
            }
        ]

        merged, stats = merge_records_by_url(
            existing, incoming, merge_provenance=True
        )

        self.assertEqual(len(merged), 1)
        self.assertEqual(
            merged[0]["search_queries"], ["AI marketing", "agentic GTM"]
        )
        self.assertEqual(merged[0]["search_windows"], ["qdr:m", "qdr:y"])
        self.assertEqual(stats["overlap_existing"], 1)


    def test_candidate_duplicates_preserve_existing_non_null_metadata(self):
        existing = [
            {
                "url": "https://linkedin.com/posts/one",
                "serp_date": "Feb 24, 2026",
                "serp_est_reactions": 42,
                "search_query": "AI marketing",
                "search_window": "qdr:m",
            }
        ]
        incoming = [
            {
                "url": "https://www.linkedin.com/posts/one?trk=share",
                "serp_date": None,
                "serp_est_reactions": None,
                "search_query": "agentic GTM",
                "search_window": "qdr:y",
            }
        ]

        merged, _ = merge_records_by_url(existing, incoming, merge_provenance=True)

        self.assertEqual(merged[0]["serp_date"], "Feb 24, 2026")
        self.assertEqual(merged[0]["serp_est_reactions"], 42)


class PipelineAccumulationTests(unittest.TestCase):
    def test_discovery_appends_and_reports_query_overlaps(self):
        import stage1_discover

        with tempfile.TemporaryDirectory() as temp_dir:
            output_path = Path(temp_dir) / "outputs" / "stage1_candidates.json"
            output_path.parent.mkdir(parents=True, exist_ok=True)
            output_path.write_text(
                json.dumps(
                    [
                        {
                            "url": "https://linkedin.com/posts/existing",
                            "search_query": "older query",
                            "search_window": "qdr:m",
                        }
                    ]
                ),
                encoding="utf-8",
            )
            discoveries = [
                [
                    {
                        "url": "https://www.linkedin.com/posts/existing?trk=share",
                        "search_query": "query one",
                        "search_window": "qdr:y",
                    },
                    {
                        "url": "https://linkedin.com/posts/new",
                        "search_query": "query one",
                        "search_window": "qdr:y",
                    },
                ],
                [
                    {
                        "url": "https://linkedin.com/posts/new/",
                        "search_query": "query two",
                        "search_window": "qdr:y",
                    }
                ],
            ]
            with (
                patch.object(stage1_discover, "PROJECT_DIR", Path(temp_dir)),
                patch.object(stage1_discover, "SERPAPI_KEY", "test-key"),
                patch.object(stage1_discover, "QUERIES", ("query one", "query two")),
                patch.object(
                    stage1_discover,
                    "discover_linkedin_urls",
                    side_effect=discoveries,
                ),
                patch.object(sys, "argv", ["stage1_discover.py", "--pages", "1"]),
                contextlib.redirect_stdout(io.StringIO()) as output,
            ):
                stage1_discover.main()

            records = json.loads(output_path.read_text(encoding="utf-8"))
            self.assertEqual(len(records), 2)
            self.assertEqual(
                records[0]["search_queries"], ["older query", "query one"]
            )
            self.assertEqual(
                records[1]["search_queries"], ["query one", "query two"]
            )
            self.assertIn("1 within this run", output.getvalue())
            self.assertIn("1 already stored", output.getvalue())

    def test_ranked_export_appends_and_refreshes_existing_urls(self):
        import stage2_enrich_and_rank

        with tempfile.TemporaryDirectory() as temp_dir:
            old_post = {
                "author": "Old author",
                "url": "https://linkedin.com/posts/existing",
                "published_at": None,
                "full_text": "old text " * 20,
                "reactions": 1,
                "comments": 0,
                "reposts": 0,
            }
            refreshed_post = {
                "author": "New author",
                "url": "https://www.linkedin.com/posts/existing?trk=share",
                "text": "refreshed text " * 20,
                "reactions": {"like": 10},
                "comments": [],
            }
            new_post = {
                "author": "Another author",
                "url": "https://linkedin.com/posts/new",
                "text": "new text " * 20,
                "reactions": {"like": 3},
                "comments": [],
            }
            job_post = {
                "author": "Recruiter",
                "url": "https://linkedin.com/posts/job-spam",
                "text": "We are hiring apply now. " * 5,
            }
            with patch.object(stage2_enrich_and_rank, "PROJECT_DIR", Path(temp_dir)):
                report = stage2_enrich_and_rank.score_and_export(
                    [refreshed_post, new_post, job_post],
                    existing_posts=[old_post],
                    candidates_by_url={
                        "https://linkedin.com/posts/existing": {
                            "serp_date": "Feb 24, 2026"
                        }
                    },
                )

            records = json.loads(
                (Path(temp_dir) / "outputs" / "stage2_enrich_and_rank.json").read_text(
                    encoding="utf-8"
                )
            )
            self.assertEqual(report["clean_posts"], 2)
            self.assertEqual(report["junk_posts"], 1)
            self.assertEqual(len(records), 2)
            self.assertEqual(list(records[0]), stage2_enrich_and_rank.OUTPUT_COLUMNS)
            refreshed = next(
                record
                for record in records
                if record["post_url"].endswith("existing")
            )
            self.assertEqual(refreshed["author_name"], "New author")
            self.assertEqual(refreshed["reactions"], 10)
            self.assertEqual(
                refreshed["published_at"], "2026-02-24T00:00:00+00:00"
            )
            with (Path(temp_dir) / "outputs" / "junk_posts.csv").open(
                encoding="utf-8", newline=""
            ) as file:
                junk = list(csv.DictReader(file))
            self.assertEqual(junk[0]["junk_reason"], "job_spam")
            with (Path(temp_dir) / "outputs" / "stage2_enrich_and_rank.csv").open(
                encoding="utf-8", newline=""
            ) as file:
                self.assertEqual(next(csv.reader(file)), stage2_enrich_and_rank.OUTPUT_COLUMNS)

    def test_stage2_text_cleaning_preserves_paragraphs_and_removes_zero_width(self):
        from stage2_enrich_and_rank import clean_text

        self.assertEqual(
            clean_text(" first\u200b  line \n\n\n\n second\tline "),
            "first line\n\nsecond line",
        )

    def test_stage2_date_parser_handles_actor_relative_dates(self):
        from datetime import datetime, timezone

        from stage2_enrich_and_rank import parse_published_at

        now = datetime(2026, 12, 5, 12, tzinfo=timezone.utc)
        self.assertEqual(
            parse_published_at("2d", now),
            "2026-12-03T12:00:00+00:00",
        )
        self.assertEqual(
            parse_published_at("Feb 24, 2026", now),
            "2026-02-24T00:00:00+00:00",
        )

    def test_stage2_falls_back_to_serp_date_and_emits_lean_schema(self):
        from datetime import datetime, timezone

        from stage2_enrich_and_rank import OUTPUT_COLUMNS, normalize_post

        now = datetime(2026, 12, 5, 12, tzinfo=timezone.utc)
        post = {
            "url": "https://www.linkedin.com/posts/example_activity-123",
            "text": "Useful AI marketing strategy. " * 4,
            "author": {"name": "Alex", "headline": "VP Marketing B2B"},
            "authorProfileUrl": "https://www.linkedin.com/in/alex?trk=profile",
            "reactions": {"like": "12", "celebrate": 2},
            "comments": "3",
        }

        row, junk_reason = normalize_post(
            post,
            serp_date="Feb 24, 2026",
            now=now,
        )

        self.assertEqual(junk_reason, None)
        self.assertEqual(list(row), OUTPUT_COLUMNS)
        self.assertEqual(row["post_id"], "123")
        self.assertEqual(row["published_at"], "2026-02-24T00:00:00+00:00")
        self.assertEqual(row["author_name"], "Alex")
        self.assertEqual(row["author_profile_url"], "https://linkedin.com/in/alex")
        self.assertEqual(row["author_seniority"], "VP/SVP")
        self.assertEqual(row["author_icp_tier"], "Tier_1_Leader")
        self.assertEqual(row["reactions"], 14)
        self.assertEqual(row["comments"], 3)

    def test_stage2_repost_handling_and_junk_routing(self):
        from stage2_enrich_and_rank import normalize_post

        original_text = "The shared post contains enough text for analysis. " * 3
        repost, junk_reason = normalize_post(
            {
                "url": "https://linkedin.com/posts/repost_activity-456",
                "isRepost": True,
                "text": "Thoughtful commentary with context about AI marketing.",
                "originalPost": {"text": original_text},
            }
        )
        self.assertEqual(junk_reason, None)
        self.assertEqual(repost["post_type"], "repost_with_thoughts")
        self.assertEqual(repost["full_text"], original_text.strip())
        self.assertIn("Thoughtful commentary", repost["repost_thoughts"])

        pure_repost, pure_reason = normalize_post(
            {
                "url": "https://linkedin.com/posts/pure_activity-457",
                "isRepost": True,
                "text": "Great read!",
                "originalPost": {"text": original_text},
            }
        )
        self.assertEqual(pure_reason, None)
        self.assertEqual(pure_repost["post_type"], "pure_repost")
        self.assertEqual(pure_repost["full_text"], original_text.strip())
        self.assertEqual(pure_repost["repost_thoughts"], "")

        junk, junk_reason = normalize_post(
            {
                "url": "https://linkedin.com/posts/empty_activity-789",
                "text": "",
            }
        )
        self.assertEqual(junk["full_text"], "")
        self.assertEqual(junk_reason, "empty_text")

    def test_stage2_selects_offset_once_and_skips_stored_posts(self):
        from stage2_enrich_and_rank import select_candidates

        candidates = [
            {"activity_id": str(index), "url": f"https://linkedin.com/posts/{index}"}
            for index in range(5)
        ]
        selected = select_candidates(
            candidates,
            [{"post_id": "1", "post_url": "https://linkedin.com/posts/1"}],
            limit=2,
            offset=1,
        )
        self.assertEqual([row["activity_id"] for row in selected], ["2", "3"])

    def test_stage2_main_migrates_completed_legacy_rows_without_api_token(self):
        import stage2_enrich_and_rank

        with tempfile.TemporaryDirectory() as temp_dir:
            project = Path(temp_dir)
            candidate = {
                "activity_id": "123",
                "url": "https://linkedin.com/posts/existing_activity-123",
                "serp_date": "Feb 24, 2026",
            }
            old_post = {
                "author": "Alex",
                "url": candidate["url"],
                "published_at": None,
                "full_text": "A useful legacy post. " * 8,
                "reactions": 4,
                "comments": 1,
                "reposts": 0,
            }
            (project / "stage1_candidates.json").write_text(
                json.dumps([candidate]), encoding="utf-8"
            )
            (project / "top_linkedin_posts.json").write_text(
                json.dumps([old_post]), encoding="utf-8"
            )
            with (
                patch.object(stage2_enrich_and_rank, "PROJECT_DIR", project),
                patch.object(stage2_enrich_and_rank, "APIFY_TOKEN", ""),
                patch.object(sys, "argv", ["stage2_enrich_and_rank.py"]),
                contextlib.redirect_stdout(io.StringIO()),
            ):
                stage2_enrich_and_rank.main()

            output = json.loads(
                (project / "outputs" / "stage2_enrich_and_rank.json").read_text(
                    encoding="utf-8"
                )
            )
            self.assertEqual(len(output), 1)
            self.assertEqual(
                output[0]["published_at"], "2026-02-24T00:00:00+00:00"
            )

    def test_classify_author_handles_vice_president_and_avoids_false_positives(self):
        from stage2_enrich_and_rank import classify_author

        self.assertEqual(
            classify_author("Vice President of Marketing | B2B SaaS", "", ""),
            ("VP/SVP", "Tier_1_Leader"),
        )
        self.assertEqual(
            classify_author("Lead Generation Specialist | B2B", "", ""),
            ("Practitioner", "Tier_2_Practitioner"),
        )
        self.assertEqual(
            classify_author("Product Owner | AI SaaS", "", ""),
            ("Practitioner", "Tier_2_Practitioner"),
        )
        self.assertEqual(
            classify_author("Partner Marketing Manager | GTM", "", ""),
            ("Practitioner", "Tier_2_Practitioner"),
        )

    def test_repost_with_thoughts_populates_full_text_when_shared_text_missing(self):
        from stage2_enrich_and_rank import normalize_post

        row, junk_reason = normalize_post(
            {
                "url": "https://linkedin.com/posts/user_activity-7456311742902546432",
                "isRepost": True,
                "commentary": "This is a detailed commentary on AI agents in B2B marketing workflows.",
            }
        )
        self.assertIsNone(junk_reason)
        self.assertEqual(row["post_type"], "repost_with_thoughts")
        self.assertNotEqual(row["full_text"], "")
        self.assertEqual(row["full_text"], row["repost_thoughts"])

    def test_csv_post_id_preserves_19_digit_string_and_graduates_junk_on_refresh(self):
        import stage2_enrich_and_rank

        long_id = "7456311742902546432"
        url = f"https://linkedin.com/posts/user_activity-{long_id}"
        with tempfile.TemporaryDirectory() as temp_dir:
            project = Path(temp_dir)
            outputs = project / "outputs"
            outputs.mkdir()
            (outputs / "junk_posts.csv").write_text(
                "post_id,post_url,published_at,post_type,full_text,repost_thoughts,"
                "hashtags,author_name,author_profile_url,author_headline,"
                "author_seniority,author_icp_tier,reactions,comments,reposts,"
                "engagement_score,velocity_score,engagement_tier,junk_reason\n"
                f"{long_id},{url},,original,short,,,Alex,,,,Tier_3_Other,0,0,0,0,0,Low,short_text\n",
                encoding="utf-8",
            )
            with patch.object(stage2_enrich_and_rank, "PROJECT_DIR", project):
                existing_junk = stage2_enrich_and_rank._existing_junk()
                self.assertEqual(existing_junk[0]["post_id"], long_id)
                self.assertIsInstance(existing_junk[0]["post_id"], str)

                selected = stage2_enrich_and_rank.select_candidates(
                    [{"activity_id": long_id, "url": url}],
                    existing_junk,
                    limit=10,
                )
                self.assertEqual(selected, [])

                report = stage2_enrich_and_rank.score_and_export(
                    [{"url": url, "text": "Refreshed full post text with plenty of detail. " * 3}],
                    existing_junk=existing_junk,
                    quiet=True,
                )
            self.assertEqual(report["clean_posts"], 1)
            self.assertEqual(report["junk_posts"], 0)

    def test_zero_engagement_posts_never_receive_top_10_pct_tier(self):
        import stage2_enrich_and_rank

        with tempfile.TemporaryDirectory() as temp_dir:
            with patch.object(stage2_enrich_and_rank, "PROJECT_DIR", Path(temp_dir)):
                stage2_enrich_and_rank.score_and_export(
                    [
                        {
                            "url": f"https://linkedin.com/posts/p{i}_activity-{100 + i}",
                            "text": "Enough text for a valid LinkedIn post in the clean table. " * 2,
                            "reactions": 0,
                        }
                        for i in range(4)
                    ],
                    quiet=True,
                )
            records = json.loads(
                (Path(temp_dir) / "outputs" / "stage2_enrich_and_rank.json").read_text(
                    encoding="utf-8"
                )
            )
            self.assertTrue(all(row["engagement_tier"] == "Low" for row in records))

    def test_fresh_scrape_overrides_stale_record_even_if_reactions_drop(self):
        import stage2_enrich_and_rank

        url = "https://linkedin.com/posts/user_activity-555"
        with tempfile.TemporaryDirectory() as temp_dir:
            with patch.object(stage2_enrich_and_rank, "PROJECT_DIR", Path(temp_dir)):
                stage2_enrich_and_rank.score_and_export(
                    [{"url": url, "text": "Fresh text content for the post. " * 3, "reactions": 2}],
                    existing_posts=[
                        {
                            "post_id": "555",
                            "post_url": url,
                            "full_text": "Stale text content for the post. " * 3,
                            "reactions": 50,
                        }
                    ],
                    quiet=True,
                )
            records = json.loads(
                (Path(temp_dir) / "outputs" / "stage2_enrich_and_rank.json").read_text(
                    encoding="utf-8"
                )
            )
            self.assertEqual(len(records), 1)
            self.assertEqual(records[0]["reactions"], 2)
            self.assertIn("Fresh text", records[0]["full_text"])

    def test_stage1_omits_tbs_when_time_window_is_empty(self):
        import stage1_discover

        captured_params = {}

        class FakeResponse:
            status_code = 200
            ok = True

            def json(self):
                return {"organic_results": []}

        class FakeSession:
            def get(self, url, params=None, timeout=None):
                captured_params.update(params or {})
                return FakeResponse()

        with patch.object(stage1_discover, "SERPAPI_KEY", "test-key"):
            stage1_discover.search_results("test query", 1, "", session=FakeSession())
        self.assertNotIn("tbs", captured_params)

    def test_stage2_records_empty_apify_response_as_junk_stub(self):
        import stage2_enrich_and_rank

        with tempfile.TemporaryDirectory() as temp_dir:
            project = Path(temp_dir)
            with (
                patch.object(stage2_enrich_and_rank, "PROJECT_DIR", project),
                patch.object(stage2_enrich_and_rank, "_post_apify_batch", return_value=[]),
                contextlib.redirect_stdout(io.StringIO()),
            ):
                stage2_enrich_and_rank.enrich_posts(
                    [{"activity_id": "999", "url": "https://linkedin.com/posts/deleted_activity-999"}],
                    batch_size=1,
                    min_chars=60,
                    existing_posts=[],
                    candidates_by_url={},
                    existing_junk=[],
                )
            with (project / "outputs" / "junk_posts.csv").open(
                encoding="utf-8", newline=""
            ) as file:
                junk = list(csv.DictReader(file))
            self.assertEqual(len(junk), 1)
            self.assertEqual(junk[0]["post_id"], "999")
            self.assertEqual(junk[0]["junk_reason"], "empty_text")

    def test_stage2_skips_apify_actor_error_items_without_poisoning_junk(self):
        import stage2_enrich_and_rank

        with tempfile.TemporaryDirectory() as temp_dir:
            project = Path(temp_dir)
            error_item = [
                {
                    "title": "Error",
                    "link": "https://www.linkedin.com/posts/user_activity-888",
                    "error": "page.waitForSelector: Timeout 10000ms exceeded.",
                }
            ]
            with (
                patch.object(stage2_enrich_and_rank, "PROJECT_DIR", project),
                patch.object(stage2_enrich_and_rank, "_post_apify_batch", return_value=error_item),
                contextlib.redirect_stdout(io.StringIO()) as output,
            ):
                posts = stage2_enrich_and_rank.enrich_posts(
                    [{"activity_id": "888", "url": "https://linkedin.com/posts/user_activity-888"}],
                    batch_size=1,
                    min_chars=60,
                    existing_posts=[],
                    candidates_by_url={},
                    existing_junk=[],
                )
            self.assertEqual(posts, [])
            self.assertIn("Warning: Apify actor", output.getvalue())
            self.assertIn("error for", output.getvalue())
            with (project / "outputs" / "junk_posts.csv").open(
                encoding="utf-8", newline=""
            ) as file:
                self.assertEqual(list(csv.DictReader(file)), [])

    def test_stage1_queries_parenthesize_or_clauses(self):
        import stage1_discover

        for query in stage1_discover.QUERIES:
            if " OR " in query:
                self.assertIn("(", query)
                self.assertIn(")", query)

    def test_stage2_actor_log_tail_redacts_token(self):
        import stage2_enrich_and_rank

        class FakeLogResponse:
            ok = True
            text = "line1\nsecret-token-123\nline3\n"

        class FakeSession:
            def get(self, url, headers=None, timeout=None):
                return FakeLogResponse()

        with patch.object(stage2_enrich_and_rank, "APIFY_TOKEN", "secret-token-123"):
            tail = stage2_enrich_and_rank._fetch_actor_log_tail(
                FakeSession(), "run-1", max_lines=2
            )
        self.assertNotIn("secret-token-123", tail)
        self.assertIn("[redacted]", tail)

    def test_apimaestro_nested_payload_normalizes_to_lean_schema(self):
        from stage2_enrich_and_rank import _build_actor_payload, normalize_post

        payload = _build_actor_payload(
            "apimaestro~linkedin-post-detail",
            [{"url": "https://linkedin.com/posts/user_activity-777"}],
        )
        self.assertEqual(
            payload, {"post_urls": ["https://linkedin.com/posts/user_activity-777"]}
        )

        row, junk_reason = normalize_post(
            {
                "post": {
                    "id": "777",
                    "url": "https://www.linkedin.com/posts/user_activity-777?trk=share",
                    "text": "Agentic AI workflows are transforming B2B marketing operations. " * 2,
                    "created_at": {"date": "2026-11-20T10:00:00Z"},
                },
                "author": {
                    "name": "Jordan Lee",
                    "headline": "VP of Marketing | B2B SaaS",
                    "profile_url": "https://www.linkedin.com/in/jordanlee?trk=p",
                },
                "stats": {"total_reactions": 45, "comments": 6, "reposts": 3},
            }
        )
        self.assertIsNone(junk_reason)
        self.assertEqual(row["post_id"], "777")
        self.assertEqual(row["published_at"], "2026-11-20T10:00:00+00:00")
        self.assertEqual(row["author_seniority"], "VP/SVP")
        self.assertEqual(row["author_icp_tier"], "Tier_1_Leader")
        self.assertEqual(row["reactions"], 45)
        self.assertEqual(row["comments"], 6)
        self.assertEqual(row["reposts"], 3)

    def test_stage2_auto_switches_to_fallback_actor_on_primary_error(self):
        import stage2_enrich_and_rank

        calls = []

        def fake_post_batch(session, batch, batch_number, actor_id="", verbose=False):
            calls.append(actor_id)
            if actor_id == "primary~actor":
                return ([{"link": batch[0]["url"], "error": "blocked"}], "run-1")
            return (
                [
                    {
                        "url": batch[0]["url"],
                        "text": "Recovered post text from fallback actor. " * 3,
                        "reactions": 12,
                    }
                ],
                "run-2",
            )

        with tempfile.TemporaryDirectory() as temp_dir:
            project = Path(temp_dir)
            with (
                patch.object(stage2_enrich_and_rank, "PROJECT_DIR", project),
                patch.object(stage2_enrich_and_rank, "_post_apify_batch", side_effect=fake_post_batch),
                contextlib.redirect_stdout(io.StringIO()) as output,
            ):
                posts = stage2_enrich_and_rank.enrich_posts(
                    [{"activity_id": "111", "url": "https://linkedin.com/posts/u_activity-111"}],
                    batch_size=1,
                    min_chars=60,
                    existing_posts=[],
                    candidates_by_url={},
                    existing_junk=[],
                    actor_id="primary~actor",
                    fallback_actor_id="fallback~actor",
                )
            self.assertEqual(calls, ["primary~actor", "fallback~actor"])
            self.assertEqual(len(posts), 1)
            self.assertIn("auto-switching to fallback actor", output.getvalue())

    def test_write_csv_with_fallback_writes_pending_on_lock_and_syncs_when_unlocked(self):
        from record_utils import atomic_write_text, write_csv_with_fallback

        with tempfile.TemporaryDirectory() as temp_dir:
            target = Path(temp_dir) / "outputs" / "stage2_enrich_and_rank.csv"
            pending = target.with_suffix(".pending.csv")

            def fail_target_only(path, content, encoding="utf-8"):
                if path == target:
                    raise PermissionError("locked")
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(content, encoding=encoding)

            with patch("record_utils.atomic_write_text", side_effect=fail_target_only):
                written = write_csv_with_fallback(target, "a,b\n1,2\n")
            self.assertEqual(written, pending)
            self.assertTrue(pending.exists())

            written_after = write_csv_with_fallback(target, "a,b\n1,2\n")
            self.assertEqual(written_after, target)
            self.assertTrue(target.exists())
            self.assertFalse(pending.exists())


if __name__ == "__main__":
    unittest.main()
