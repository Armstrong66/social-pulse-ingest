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
"""


class BronzeStateDB:
    """SQLite WAL state manager for Bronze entities, raw posts, and fetch run ledgers."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.db_path)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA foreign_keys=ON;")
        self.conn.executescript(SCHEMA_SQL)
        self.conn.commit()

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
                    headline, icp_tier, source, status, sync_cadence, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
        """Insert or update a raw post; returns 'inserted' or 'updated'."""
        existing = self.conn.execute(
            "SELECT post_id FROM raw_posts WHERE post_id = ?", (post["post_id"],)
        ).fetchone()

        if existing is None:
            self.conn.execute(
                """
                INSERT INTO raw_posts (
                    post_id, content_hash, entity_id, platform, post_url, published_at,
                    scraped_at, post_type, original_post_id, original_author_url,
                    author_name, author_profile_url, author_headline,
                    full_text, repost_thoughts, hashtags, reactions, comments, reposts,
                    lang, junk_reason, raw_json_path
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                ),
            )
            self.conn.commit()
            return "inserted"

        self.conn.execute(
            """
            UPDATE raw_posts
            SET reactions = ?, comments = ?, reposts = ?, scraped_at = ?,
                author_headline = COALESCE(NULLIF(?, ''), author_headline),
                raw_json_path = COALESCE(NULLIF(?, ''), raw_json_path)
            WHERE post_id = ?
            """,
            (
                int(post.get("reactions", 0)),
                int(post.get("comments", 0)),
                int(post.get("reposts", 0)),
                post["scraped_at"],
                post.get("author_headline", ""),
                post.get("raw_json_path", ""),
                post["post_id"],
            ),
        )
        self.conn.commit()
        return "updated"

    def list_active_seeds(self, limit: int = 0, cadence: str = "") -> list[dict]:
        sql = "SELECT * FROM seed_entities WHERE status = 'active'"
        params: list = []
        if cadence:
            sql += " AND sync_cadence = ?"
            params.append(cadence)
        sql += " ORDER BY created_at ASC"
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

    def fetch_posts_for_silver(self) -> list[dict]:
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
        return [dict(row) for row in self.conn.execute(sql).fetchall()]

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
