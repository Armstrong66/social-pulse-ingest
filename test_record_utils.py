import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from record_utils import canonical_url, merge_records_by_url


class CanonicalUrlTests(unittest.TestCase):
    def test_removes_tracking_query_trailing_slash_and_www(self):
        self.assertEqual(
            canonical_url("https://www.linkedin.com/posts/example/?trk=share"),
            "https://linkedin.com/posts/example",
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


class PipelineAccumulationTests(unittest.TestCase):
    def test_discovery_appends_and_reports_query_overlaps(self):
        import stage1_discover

        with tempfile.TemporaryDirectory() as temp_dir:
            output_path = Path(temp_dir) / "stage1_candidates.json"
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
            with patch.object(stage2_enrich_and_rank, "PROJECT_DIR", Path(temp_dir)):
                count = stage2_enrich_and_rank.score_and_export(
                    [refreshed_post, new_post],
                    existing_posts=[old_post],
                )

            records = json.loads(
                (Path(temp_dir) / "top_linkedin_posts.json").read_text(
                    encoding="utf-8"
                )
            )
            self.assertEqual(count, 2)
            self.assertEqual(len(records), 2)
            refreshed = next(
                record for record in records if record["url"].endswith("existing")
            )
            self.assertEqual(refreshed["author"], "New author")
            self.assertEqual(refreshed["reactions"], 10)


if __name__ == "__main__":
    unittest.main()
