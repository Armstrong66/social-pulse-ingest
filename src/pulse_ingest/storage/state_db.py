import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS seed_entities (
    entity_id TEXT PRIMARY KEY,
    member_urn TEXT DEFAULT '',
    entity_type TEXT NOT NULL,
    profile_url TEXT NOT NULL,
    display_name TEXT DEFAULT '',
    headline TEXT DEFAULT '',
    icp_tier TEXT DEFAULT 'Tier_3_Other',
    source TEXT DEFAULT 'manual',
    status TEXT DEFAULT 'active',
    sync_cadence TEXT DEFAULT 'weekly',
    empty_sync_streak INTEGER DEFAULT 0,
    last_scraped_at TEXT DEFAULT '',
    newest_post_at TEXT DEFAULT '',
    oldest_post_at TEXT DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS raw_posts (
    post_id TEXT PRIMARY KEY,
    content_hash TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    platform TEXT NOT NULL DEFAULT 'linkedin',
    post_url TEXT NOT NULL,
    published_at TEXT DEFAULT '',
    scraped_at TEXT NOT NULL,
    post_type TEXT DEFAULT 'original',
    original_post_id TEXT DEFAULT '',
    original_author_url TEXT DEFAULT '',
    author_name TEXT DEFAULT '',
    author_profile_url TEXT DEFAULT '',
    author_headline TEXT DEFAULT '',
    full_text TEXT DEFAULT '',
    repost_thoughts TEXT DEFAULT '',
    hashtags TEXT DEFAULT '',
    reactions INTEGER DEFAULT 0,
    comments INTEGER DEFAULT 0,
    reposts INTEGER DEFAULT 0,
    lang TEXT DEFAULT '',
    junk_reason TEXT DEFAULT '',
    raw_json_path TEXT DEFAULT '',
    FOREIGN KEY (entity_id) REFERENCES seed_entities(entity_id)
);

CREATE INDEX IF NOT EXISTS idx_raw_posts_content_hash ON raw_posts(content_hash);
CREATE INDEX IF NOT EXISTS idx_raw_posts_entity_id ON raw_posts(entity_id);
CREATE INDEX IF NOT EXISTS idx_raw_posts_published_at ON raw_posts(published_at);

CREATE TABLE IF NOT EXISTS vendor_usage (
    month_key TEXT NOT NULL,
    provider_name TEXT NOT NULL,
    branch TEXT NOT NULL DEFAULT 'sustainable',
    credits_used REAL DEFAULT 0.0,
    records_fetched INTEGER DEFAULT 0,
    failed_calls INTEGER DEFAULT 0,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (month_key, provider_name)
);

CREATE TABLE IF NOT EXISTS fetch_runs (
    run_id TEXT PRIMARY KEY,
    provider TEXT NOT NULL,
    mode TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT DEFAULT '',
    credits_used REAL DEFAULT 0.0,
    profiles_fetched INTEGER DEFAULT 0,
    new_posts INTEGER DEFAULT 0,
    updated_posts INTEGER DEFAULT 0,
    errors_count INTEGER DEFAULT 0,
    audit_summary_json TEXT DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS xray_cursors (
    provider_name TEXT NOT NULL,
    query TEXT NOT NULL,
    next_page INTEGER NOT NULL DEFAULT 1,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (provider_name, query)
);
"""


class BronzeStateDB:
    """SQLite WAL state manager for Bronze entities, raw posts, and fetch run ledgers."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.db_path)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA busy_timeout=15000;")
        self.conn.execute("PRAGMA foreign_keys=ON;")
        self.conn.executescript(SCHEMA_SQL)
        self._run_migrations()
        self.conn.commit()

    def _run_migrations(self) -> None:
        """Additive, non-destructive schema migrations for multi-branch provenance."""
        migrations = {
            "raw_posts": (
                ("source_vendor", "TEXT DEFAULT ''"),
                ("provider_branch", "TEXT DEFAULT ''"),
                ("first_seen_vendor", "TEXT DEFAULT ''"),
                ("last_updated_vendor", "TEXT DEFAULT ''"),
                ("adapter_version", "TEXT DEFAULT ''"),
            ),
            "seed_entities": (
                ("source_vendor", "TEXT DEFAULT ''"),
                ("provider_branch", "TEXT DEFAULT ''"),
            ),
        }
        for table, cols in migrations.items():
            existing_cols = {
                row["name"]
                for row in self.conn.execute(f"PRAGMA table_info({table})").fetchall()
            }
            for col_name, col_def in cols:
                if col_name not in existing_cols:
                    self.conn.execute(
                        f"ALTER TABLE {table} ADD COLUMN {col_name} {col_def}"
                    )
        self.conn.execute(
            """
            UPDATE seed_entities
            SET profile_url = REPLACE(profile_url, 'https://linkedin.com/https///', 'https://')
            WHERE profile_url LIKE 'https://linkedin.com/https///%'
            """
        )
        self.conn.execute(
            """
            UPDATE seed_entities
            SET status = 'invalid_post_url'
            WHERE status = 'active'
              AND (entity_id LIKE 'http%' OR profile_url LIKE '%/posts/%')
            """
        )

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> "BronzeStateDB":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def upsert_seed_entity(self, entity: dict) -> str:
        """Insert or update a seed entity; returns 'inserted' or 'updated'."""
        now = datetime.now(timezone.utc).isoformat()
        existing = self.conn.execute(
            "SELECT entity_id, headline, display_name, icp_tier FROM seed_entities WHERE entity_id = ?",
            (entity["entity_id"],),
        ).fetchone()

        if existing is None:
            self.conn.execute(
                """
                INSERT INTO seed_entities (
                    entity_id, member_urn, entity_type, profile_url, display_name,
                    headline, icp_tier, source, source_vendor, provider_branch,
                    status, sync_cadence, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    entity["entity_id"],
                    entity.get("member_urn", ""),
                    entity.get("entity_type", "person"),
                    entity["profile_url"],
                    entity.get("display_name", ""),
                    entity.get("headline", ""),
                    entity.get("icp_tier", "Tier_3_Other"),
                    entity.get("source", "manual"),
                    entity.get("source_vendor", ""),
                    entity.get("provider_branch", ""),
                    entity.get("status", "active"),
                    entity.get("sync_cadence", "weekly"),
                    now,
                    now,
                ),
            )
            self.conn.commit()
            return "inserted"

        self.conn.execute(
            """
            UPDATE seed_entities
            SET display_name = COALESCE(NULLIF(?, ''), display_name),
                headline = COALESCE(NULLIF(?, ''), headline),
                icp_tier = CASE WHEN ? != '' AND ? != 'Tier_3_Other' THEN ? ELSE icp_tier END,
                updated_at = ?
            WHERE entity_id = ?
            """,
            (
                entity.get("display_name", ""),
                entity.get("headline", ""),
                entity.get("icp_tier", ""),
                entity.get("icp_tier", ""),
                entity.get("icp_tier", ""),
                now,
                entity["entity_id"],
            ),
        )
        self.conn.commit()
        return "updated"

    def upsert_raw_post(self, post: dict) -> str:
        """Monotonic, non-destructive insert/update; preserves MAX engagement and non-empty metadata."""
        entity_id = post["entity_id"]
        if (
            self.conn.execute(
                "SELECT 1 FROM seed_entities WHERE entity_id = ?", (entity_id,)
            ).fetchone()
            is None
        ):
            profile_url = post.get("author_profile_url") or (
                post["entity_id"]
                if entity_id.startswith("http")
                else (
                    f"https://linkedin.com/{entity_id.replace(':', '/')}"
                    if ":" in entity_id
                    else post.get("post_url", "")
                )
            )
            is_invalid_post_seed = entity_id.startswith("http") or "/posts/" in profile_url
            self.upsert_seed_entity(
                {
                    "entity_id": entity_id,
                    "entity_type": "company" if "/company/" in profile_url else "person",
                    "profile_url": profile_url,
                    "display_name": post.get("author_name", ""),
                    "headline": post.get("author_headline", ""),
                    "status": "invalid_post_url" if is_invalid_post_seed else "active",
                    "source": "auto_discovered",
                    "source_vendor": post.get("source_vendor", ""),
                    "provider_branch": post.get("provider_branch", ""),
                }
            )

        existing = self.conn.execute(
            "SELECT post_id FROM raw_posts WHERE post_id = ?", (post["post_id"],)
        ).fetchone()
        vendor = post.get("source_vendor", "")
        branch = post.get("provider_branch", "")

        if existing is None:
            self.conn.execute(
                """
                INSERT INTO raw_posts (
                    post_id, content_hash, entity_id, platform, post_url, published_at,
                    scraped_at, post_type, original_post_id, original_author_url,
                    author_name, author_profile_url, author_headline,
                    full_text, repost_thoughts, hashtags, reactions, comments, reposts,
                    lang, junk_reason, raw_json_path,
                    source_vendor, provider_branch, first_seen_vendor, last_updated_vendor, adapter_version
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    post["post_id"],
                    post["content_hash"],
                    post["entity_id"],
                    post.get("platform", "linkedin"),
                    post["post_url"],
                    post.get("published_at", ""),
                    post["scraped_at"],
                    post.get("post_type", "original"),
                    post.get("original_post_id", ""),
                    post.get("original_author_url", ""),
                    post.get("author_name", ""),
                    post.get("author_profile_url", ""),
                    post.get("author_headline", ""),
                    post.get("full_text", ""),
                    post.get("repost_thoughts", ""),
                    post.get("hashtags", ""),
                    int(post.get("reactions", 0)),
                    int(post.get("comments", 0)),
                    int(post.get("reposts", 0)),
                    post.get("lang", ""),
                    post.get("junk_reason", ""),
                    post.get("raw_json_path", ""),
                    vendor,
                    branch,
                    post.get("first_seen_vendor", vendor),
                    post.get("last_updated_vendor", vendor),
                    post.get("adapter_version", "0.3.0"),
                ),
            )
            self.conn.commit()
            return "inserted"

        self.conn.execute(
            """
            UPDATE raw_posts
            SET reactions = MAX(reactions, ?),
                comments = MAX(comments, ?),
                reposts = MAX(reposts, ?),
                scraped_at = ?,
                author_name = COALESCE(NULLIF(?, ''), author_name),
                author_profile_url = COALESCE(NULLIF(?, ''), author_profile_url),
                author_headline = COALESCE(NULLIF(?, ''), author_headline),
                original_post_id = COALESCE(NULLIF(?, ''), original_post_id),
                original_author_url = COALESCE(NULLIF(?, ''), original_author_url),
                last_updated_vendor = COALESCE(NULLIF(?, ''), last_updated_vendor),
                raw_json_path = COALESCE(NULLIF(?, ''), raw_json_path)
            WHERE post_id = ?
            """,
            (
                int(post.get("reactions", 0)),
                int(post.get("comments", 0)),
                int(post.get("reposts", 0)),
                post["scraped_at"],
                post.get("author_name", ""),
                post.get("author_profile_url", ""),
                post.get("author_headline", ""),
                post.get("original_post_id", ""),
                post.get("original_author_url", ""),
                vendor,
                post.get("raw_json_path", ""),
                post["post_id"],
            ),
        )
        self.conn.commit()
        return "updated"

    def list_active_seeds(
        self,
        limit: int = 0,
        cadence: str = "",
        entity_type: str = "",
        only_unscraped: bool = False,
    ) -> list[dict]:
        sql = (
            "SELECT * FROM seed_entities WHERE status = 'active' "
            "AND entity_id NOT LIKE 'http%' AND profile_url NOT LIKE '%/posts/%'"
        )
        params: list = []
        if cadence:
            sql += " AND sync_cadence = ?"
            params.append(cadence)
        if entity_type:
            sql += " AND entity_type = ?"
            params.append(entity_type)
        if only_unscraped:
            sql += " AND (last_scraped_at = '' OR last_scraped_at IS NULL)"
        sql += " ORDER BY CASE WHEN last_scraped_at = '' OR last_scraped_at IS NULL THEN 0 ELSE 1 END, empty_sync_streak ASC, created_at ASC"
        if limit > 0:
            sql += f" LIMIT {int(limit)}"
        return [dict(row) for row in self.conn.execute(sql, params).fetchall()]

    def has_post(self, post_id: str) -> bool:
        row = self.conn.execute(
            "SELECT 1 FROM raw_posts WHERE post_id = ?", (post_id,)
        ).fetchone()
        return row is not None

    def update_seed_watermark(
        self,
        entity_id: str,
        *,
        newest_post_at: str = "",
        oldest_post_at: str = "",
        had_new_posts: bool = True,
    ) -> None:
        now = datetime.now(timezone.utc).isoformat()
        row = self.conn.execute(
            "SELECT empty_sync_streak, newest_post_at, oldest_post_at FROM seed_entities WHERE entity_id = ?",
            (entity_id,),
        ).fetchone()
        if row is None:
            return
        streak = 0 if had_new_posts else int(row["empty_sync_streak"] or 0) + 1
        new_newest = max(newest_post_at, row["newest_post_at"] or "")
        candidates_old = [x for x in (oldest_post_at, row["oldest_post_at"] or "") if x]
        new_oldest = min(candidates_old) if candidates_old else ""
        cadence = "quarterly" if streak >= 4 else "weekly"
        self.conn.execute(
            """
            UPDATE seed_entities
            SET last_scraped_at = ?, newest_post_at = ?, oldest_post_at = ?,
                empty_sync_streak = ?, sync_cadence = ?, updated_at = ?
            WHERE entity_id = ?
            """,
            (now, new_newest, new_oldest, streak, cadence, now, entity_id),
        )
        self.conn.commit()

    def deactivate_seed(self, entity_id: str, *, reason: str = "dead_404") -> bool:
        """Mark a permanently dead seed (e.g. 404 profile) inactive so future runs skip it."""
        now = datetime.now(timezone.utc).isoformat()
        cur = self.conn.execute(
            """
            UPDATE seed_entities
            SET status = ?, last_scraped_at = ?, updated_at = ?
            WHERE entity_id = ? AND status = 'active'
            """,
            (reason, now, now, entity_id),
        )
        self.conn.commit()
        return cur.rowcount > 0

    def iter_posts_for_silver(self, chunk_size: int = 10000):
        """Stream Bronze posts joined with seed metadata in bounded-memory chunks."""
        sql = """
        SELECT
            rp.*,
            se.display_name AS seed_display_name,
            se.headline AS seed_headline,
            se.profile_url AS seed_profile_url,
            se.entity_type AS seed_entity_type
        FROM raw_posts rp
        LEFT JOIN seed_entities se ON rp.entity_id = se.entity_id
        ORDER BY rp.published_at DESC, rp.post_id DESC
        """
        cur = self.conn.execute(sql)
        while True:
            batch = cur.fetchmany(max(1, int(chunk_size)))
            if not batch:
                break
            yield [dict(row) for row in batch]

    def fetch_posts_for_silver(self) -> list[dict]:
        return [row for chunk in self.iter_posts_for_silver() for row in chunk]

    def record_vendor_usage(
        self,
        provider_name: str,
        branch: str,
        *,
        credits_used: float = 0.0,
        records_fetched: int = 0,
        failed_calls: int = 0,
        month_key: str | None = None,
    ) -> None:
        now = datetime.now(timezone.utc)
        mkey = month_key or now.strftime("%Y-%m")
        self.conn.execute(
            """
            INSERT INTO vendor_usage (
                month_key, provider_name, branch, credits_used, records_fetched, failed_calls, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(month_key, provider_name) DO UPDATE SET
                credits_used = credits_used + excluded.credits_used,
                records_fetched = records_fetched + excluded.records_fetched,
                failed_calls = failed_calls + excluded.failed_calls,
                updated_at = excluded.updated_at
            """,
            (mkey, provider_name, branch, float(credits_used), int(records_fetched), int(failed_calls), now.isoformat()),
        )
        self.conn.commit()

    def get_vendor_credits_used(self, provider_name: str, branch: str, month_key: str | None = None) -> float:
        if branch == "burst":
            row = self.conn.execute(
                "SELECT COALESCE(SUM(credits_used), 0.0) FROM vendor_usage WHERE provider_name = ?",
                (provider_name,),
            ).fetchone()
            return float(row[0])
        mkey = month_key or datetime.now(timezone.utc).strftime("%Y-%m")
        row = self.conn.execute(
            "SELECT COALESCE(credits_used, 0.0) FROM vendor_usage WHERE month_key = ? AND provider_name = ?",
            (mkey, provider_name),
        ).fetchone()
        return float(row[0]) if row else 0.0

    def get_provider_attribution(self) -> list[dict]:
        rows = self.conn.execute(
            """
            SELECT
                COALESCE(NULLIF(source_vendor, ''), 'unknown') AS vendor,
                COALESCE(NULLIF(provider_branch, ''), 'unknown') AS branch,
                COUNT(*) AS total_posts
            FROM raw_posts
            GROUP BY vendor, branch
            ORDER BY total_posts DESC
            """
        ).fetchall()
        return [dict(r) for r in rows]

    def get_all_vendor_usage(self) -> list[dict]:
        rows = self.conn.execute(
            "SELECT * FROM vendor_usage ORDER BY month_key DESC, provider_name ASC"
        ).fetchall()
        return [dict(r) for r in rows]

    def snowball_seeds_from_posts(self, min_refs: int = 2) -> dict[str, int]:
        """Extract reposted/mentioned LinkedIn authors from raw_posts at $0 cost."""
        import re
        from collections import defaultdict
        from pulse_ingest.core.urls import canonical_url, extract_entity_id

        mention_re = re.compile(
            r"https?://(?:[a-z]{2}\.|www\.)?linkedin\.com/(?:in|company)/[A-Za-z0-9_-]+",
            re.IGNORECASE,
        )
        post_slug_re = re.compile(r"linkedin\.com/posts/([a-zA-Z0-9-]+)_", re.IGNORECASE)
        known_ids = {
            r[0] for r in self.conn.execute("SELECT entity_id FROM seed_entities").fetchall()
        }
        refs_by_candidate: dict[str, set[str]] = defaultdict(set)
        url_by_candidate: dict[str, str] = {}

        rows = self.conn.execute(
            "SELECT entity_id, post_url, original_author_url, author_profile_url, full_text, repost_thoughts FROM raw_posts"
        ).fetchall()
        for row in rows:
            src_entity = row["entity_id"]
            candidates: list[str] = []
            if row["original_author_url"]:
                candidates.append(row["original_author_url"])
            if row["author_profile_url"]:
                candidates.append(row["author_profile_url"])
            text = f"{row['full_text'] or ''}\n{row['repost_thoughts'] or ''}"
            candidates.extend(mention_re.findall(text))
            slug_match = post_slug_re.search(row["post_url"] or "")
            if slug_match:
                slug = slug_match.group(1).lower()
                if (
                    len(slug) >= 3
                    and not slug.isdigit()
                    and f"in:{slug}" not in known_ids
                    and f"company:{slug}" not in known_ids
                    and slug not in {"activity", "ugcpost", "share", "posts", "feed"}
                ):
                    candidates.append(f"https://www.linkedin.com/in/{slug}")

            for raw_url in candidates:
                norm = canonical_url(raw_url)
                if not ("/in/" in norm or "/company/" in norm):
                    continue
                cid = extract_entity_id(norm)
                if cid == src_entity or cid in known_ids:
                    continue
                if cid.startswith("in:") and f"company:{cid.split(':', 1)[1]}" in known_ids:
                    continue
                refs_by_candidate[cid].add(src_entity)
                url_by_candidate[cid] = norm

        inserted = 0
        for cid, src_set in refs_by_candidate.items():
            if len(src_set) < min_refs:
                continue
            url = url_by_candidate[cid]
            etype = "company" if "/company/" in url else "person"
            self.upsert_seed_entity(
                {
                    "entity_id": cid,
                    "entity_type": etype,
                    "profile_url": url,
                    "display_name": cid.split(":", 1)[-1].replace("-", " ").title(),
                    "icp_tier": "Tier_2_Practitioner",
                    "source": "snowball",
                    "source_vendor": "snowball_free",
                    "provider_branch": "sustainable",
                }
            )
            inserted += 1
        return {
            "candidates_found": len(refs_by_candidate),
            "promoted_seeds": inserted,
        }

    def record_fetch_run(self, run: dict) -> None:
        self.conn.execute(
            """
            INSERT OR REPLACE INTO fetch_runs (
                run_id, provider, mode, started_at, finished_at, credits_used,
                profiles_fetched, new_posts, updated_posts, errors_count, audit_summary_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run["run_id"],
                run["provider"],
                run["mode"],
                run["started_at"],
                run.get("finished_at", datetime.now(timezone.utc).isoformat()),
                float(run.get("credits_used", 0.0)),
                int(run.get("profiles_fetched", 0)),
                int(run.get("new_posts", 0)),
                int(run.get("updated_posts", 0)),
                int(run.get("errors_count", 0)),
                json.dumps(run.get("audit_summary", {})),
            ),
        )
        self.conn.commit()

    def get_xray_next_page(self, provider_name: str, query: str) -> int:
        row = self.conn.execute(
            "SELECT next_page FROM xray_cursors WHERE provider_name = ? AND query = ?",
            (provider_name, query),
        ).fetchone()
        return int(row[0]) if row else 1

    def set_xray_next_page(self, provider_name: str, query: str, next_page: int) -> None:
        now = datetime.now(timezone.utc).isoformat()
        self.conn.execute(
            """
            INSERT INTO xray_cursors (provider_name, query, next_page, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(provider_name, query) DO UPDATE SET
                next_page = excluded.next_page,
                updated_at = excluded.updated_at
            """,
            (provider_name, query, max(1, int(next_page)), now),
        )
        self.conn.commit()

    def get_status_summary(self) -> dict:
        seeds_total = self.conn.execute("SELECT COUNT(*) FROM seed_entities").fetchone()[0]
        seeds_active = self.conn.execute(
            "SELECT COUNT(*) FROM seed_entities WHERE status = 'active'"
        ).fetchone()[0]
        posts_total = self.conn.execute("SELECT COUNT(*) FROM raw_posts").fetchone()[0]
        runs_total = self.conn.execute("SELECT COUNT(*) FROM fetch_runs").fetchone()[0]
        credits_total = self.conn.execute(
            "SELECT COALESCE(SUM(credits_used), 0.0) FROM fetch_runs"
        ).fetchone()[0]
        return {
            "seed_entities_total": seeds_total,
            "seed_entities_active": seeds_active,
            "raw_posts_total": posts_total,
            "fetch_runs_total": runs_total,
            "cumulative_credits_used": round(float(credits_total), 4),
        }
