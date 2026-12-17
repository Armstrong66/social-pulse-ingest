import os
import time
from dataclasses import dataclass, field
from pathlib import Path

import httpx
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from pulse_ingest.adapters.base import (
    FetchPageResult,
    NormalizedRawPost,
    looks_truncated,
    safe_int,
    save_raw_bronze_json,
)
from pulse_ingest.core.urls import canonical_url, extract_entity_id, extract_post_id


class QuotaExhaustedError(RuntimeError):
    """Raised when a provider's free/monthly/lifetime quota is exhausted."""


class ProviderDownError(RuntimeError):
    """Raised when a provider returns persistent 429/5xx errors."""


class SnapshotTimeoutError(ProviderDownError):
    """Raised when a Bright Data snapshot exceeds max_wait_s; preserves snapshot_id for recovery."""

    def __init__(self, snapshot_id: str, max_wait_s: float) -> None:
        self.snapshot_id = snapshot_id
        self.max_wait_s = max_wait_s
        super().__init__(f"Bright Data snapshot {snapshot_id} timed out after {max_wait_s}s")


@dataclass
class BatchFetchResult:
    provider: str
    branch: str
    posts: list[NormalizedRawPost] = field(default_factory=list)
    failed_entities: list[dict] = field(default_factory=list)
    credits_used: float = 0.0
    raw_json_path: str = ""
    error: str = ""


class BrightDataPostsAdapter:
    """Bright Data Web Scraper API (REST v3) adapter for LinkedIn profile/company posts."""

    provider_name = "brightdata_posts"
    branch = "sustainable"
    base_url = "https://api.brightdata.com/datasets/v3"

    def __init__(
        self,
        api_key: str | None = None,
        dataset_id: str = "gd_lyy3tktm25m4avu764",
        poll_interval_s: float = 5.0,
        max_wait_s: float | None = None,
    ) -> None:
        self.api_key = (
            api_key
            if api_key is not None
            else (
                os.getenv("BRIGHTDATA_API_KEY")
                or os.getenv("BRIGHTDATA_TOKEN")
                or os.getenv("BRIGHT_DATA_API_KEY")
                or ""
            )
        )
        self.dataset_id = dataset_id
        self.poll_interval_s = poll_interval_s
        self.max_wait_s = (
            float(max_wait_s)
            if max_wait_s is not None
            else float(os.getenv("BRIGHTDATA_MAX_WAIT_S", "600.0"))
        )

    def is_configured(self) -> bool:
        return bool(self.api_key) and not self.api_key.startswith("YOUR_")

    @retry(
        retry=retry_if_exception_type(httpx.TransportError),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=8),
        reraise=True,
    )
    def _trigger_snapshot(
        self, client: httpx.Client, inputs: list[dict]
    ) -> str:
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }
        params = {
            "dataset_id": self.dataset_id,
            "include_errors": "true",
            "type": "discover_new",
            "discover_by": "profile_url",
        }
        resp = client.post(
            f"{self.base_url}/trigger",
            headers=headers,
            params=params,
            json=inputs,
        )
        if resp.status_code in (401, 402, 403):
            raise QuotaExhaustedError(f"Bright Data auth/quota error ({resp.status_code}): {resp.text[:200]}")
        if resp.status_code == 429 or resp.status_code >= 500:
            raise ProviderDownError(f"Bright Data HTTP {resp.status_code}: {resp.text[:200]}")
        if resp.status_code >= 400:
            raise ProviderDownError(f"Bright Data HTTP {resp.status_code}: {resp.text[:300]}")
        resp.raise_for_status()
        snapshot_id = resp.json().get("snapshot_id", "")
        if not snapshot_id:
            raise ProviderDownError(f"Bright Data returned no snapshot_id: {resp.text[:200]}")
        return str(snapshot_id)

    def _poll_and_download(self, client: httpx.Client, snapshot_id: str) -> list[dict]:
        headers = {"Authorization": f"Bearer {self.api_key}"}
        deadline = time.monotonic() + self.max_wait_s
        while time.monotonic() < deadline:
            prog = client.get(f"{self.base_url}/progress/{snapshot_id}", headers=headers)
            if prog.status_code == 200:
                status = str(prog.json().get("status", "")).lower()
                if status == "ready":
                    break
                if status in {"failed", "canceled"}:
                    raise ProviderDownError(f"Bright Data snapshot {snapshot_id} {status}")
            time.sleep(self.poll_interval_s)
        else:
            raise SnapshotTimeoutError(snapshot_id, self.max_wait_s)

        dl = client.get(
            f"{self.base_url}/snapshot/{snapshot_id}",
            headers=headers,
            params={"format": "json"},
            timeout=120.0,
        )
        dl.raise_for_status()
        data = dl.json()
        return data if isinstance(data, list) else []

    def _parse_items(
        self, raw_items: list[dict], entities_by_id: dict[str, dict]
    ) -> tuple[list[NormalizedRawPost], list[dict]]:
        posts: list[NormalizedRawPost] = []
        failed: list[dict] = []

        for item in raw_items:
            if not isinstance(item, dict):
                continue
            input_url = ""
            if isinstance(item.get("input"), dict):
                input_url = str(item["input"].get("url") or "")
            author_url = canonical_url(
                item.get("user_url")
                or item.get("author_profile_url")
                or item.get("profile_url")
                or input_url
            )
            input_entity_id = extract_entity_id(input_url) if input_url else ""
            author_entity_id = extract_entity_id(author_url) if author_url else ""
            if input_entity_id in entities_by_id:
                entity_id = input_entity_id
            elif author_entity_id in entities_by_id:
                entity_id = author_entity_id
            else:
                entity_id = input_entity_id or author_entity_id

            if item.get("error"):
                failed.append(
                    {
                        "entity_id": entity_id or "unknown",
                        "url": input_url or author_url,
                        "error": str(item.get("error")),
                    }
                )
                continue

            post_url = canonical_url(item.get("url") or item.get("post_url") or "")
            post_id = extract_post_id(post_url, item.get("id") or item.get("post_id") or "")
            if not post_id:
                failed.append(
                    {
                        "entity_id": entity_id or "unknown",
                        "url": post_url or input_url,
                        "error": "missing_post_id",
                    }
                )
                continue

            text = str(item.get("post_text") or item.get("text") or item.get("headline") or "").strip()
            repost_obj = item.get("repost") if isinstance(item.get("repost"), dict) else {}
            is_repost = bool(repost_obj or item.get("is_repost"))
            orig_text = str(repost_obj.get("repost_text") or repost_obj.get("text") or "").strip()
            full_text = orig_text if (is_repost and orig_text) else text
            repost_thoughts = text if (is_repost and orig_text and text != orig_text) else ""
            seed = entities_by_id.get(entity_id, {})

            posts.append(
                NormalizedRawPost(
                    post_id=post_id,
                    post_url=post_url,
                    entity_id=entity_id or extract_entity_id(author_url or post_url),
                    platform="linkedin",
                    api_published_at=str(item.get("date_posted") or item.get("published_at") or ""),
                    post_type=(
                        "repost_with_thoughts"
                        if repost_thoughts
                        else ("pure_repost" if is_repost else "original")
                    ),
                    original_post_id=extract_post_id(
                        repost_obj.get("repost_url") or "", repost_obj.get("repost_id") or ""
                    ),
                    original_author_url=canonical_url(repost_obj.get("repost_user_url") or ""),
                    author_name=str(
                        item.get("user_id") or item.get("author_name") or seed.get("display_name") or ""
                    ),
                    author_profile_url=author_url or seed.get("profile_url", ""),
                    author_headline=str(
                        item.get("user_title") or item.get("author_headline") or seed.get("headline") or ""
                    ),
                    full_text=full_text,
                    repost_thoughts=repost_thoughts,
                    reactions=safe_int(
                        item.get("num_likes") or item.get("reactions") or item.get("likes")
                    ),
                    comments=safe_int(item.get("num_comments") or item.get("comments")),
                    reposts=safe_int(item.get("num_shares") or item.get("reposts")),
                    is_truncated=looks_truncated(full_text),
                    raw_payload=item,
                )
            )
        return posts, failed

    def fetch_batch(
        self,
        entities: list[dict],
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        bronze_dir: Path | None = None,
        run_id: str = "",
    ) -> BatchFetchResult:
        inputs = []
        entities_by_id: dict[str, dict] = {}
        skipped_failed: list[dict] = []
        for entity in entities:
            profile_url = str(entity.get("profile_url") or "").strip()
            if entity.get("entity_type") == "company" or "/company/" in profile_url.lower():
                skipped_failed.append(
                    {
                        "entity_id": entity["entity_id"],
                        "url": profile_url,
                        "error": "brightdata discover_by=profile_url supports /in/ profiles only",
                    }
                )
                continue
            if not profile_url.startswith("http") or "/in/" not in profile_url.lower():
                skipped_failed.append(
                    {
                        "entity_id": entity["entity_id"],
                        "url": profile_url,
                        "error": "missing_or_invalid_profile_url",
                    }
                )
                continue
            entities_by_id[entity["entity_id"]] = entity
            entry: dict = {"url": profile_url}
            if start_date:
                entry["start_date"] = start_date
            if end_date:
                entry["end_date"] = end_date
            inputs.append(entry)

        if not inputs:
            return BatchFetchResult(
                provider=self.provider_name,
                branch=self.branch,
                failed_entities=skipped_failed,
            )

        with httpx.Client(timeout=60.0) as client:
            snapshot_id = self._trigger_snapshot(client, inputs)
            raw_items = self._poll_and_download(client, snapshot_id)

        raw_path = save_raw_bronze_json(
            bronze_dir, self.provider_name, run_id, f"batch_{len(inputs)}", raw_items
        )
        posts, failed = self._parse_items(raw_items, entities_by_id)
        return BatchFetchResult(
            provider=self.provider_name,
            branch=self.branch,
            posts=posts,
            failed_entities=[*skipped_failed, *failed],
            credits_used=float(len(raw_items)),
            raw_json_path=raw_path,
        )

    def fetch_snapshot(
        self,
        snapshot_id: str,
        entities_by_id: dict[str, dict] | None = None,
        *,
        bronze_dir: Path | None = None,
        run_id: str = "",
    ) -> BatchFetchResult:
        """Poll and download an already-triggered Bright Data snapshot by ID."""
        with httpx.Client(timeout=60.0) as client:
            raw_items = self._poll_and_download(client, snapshot_id)
        raw_path = save_raw_bronze_json(
            bronze_dir, self.provider_name, run_id or "recover", f"snapshot_{snapshot_id}", raw_items
        )
        posts, failed = self._parse_items(raw_items, entities_by_id or {})
        return BatchFetchResult(
            provider=self.provider_name,
            branch=self.branch,
            posts=posts,
            failed_entities=failed,
            credits_used=float(len(raw_items)),
            raw_json_path=raw_path,
        )

    def fetch_page(
        self,
        entity: dict,
        cursor: str = "",
        max_posts: int = 20,
        bronze_dir: Path | None = None,
        run_id: str = "",
    ) -> FetchPageResult:
        try:
            batch_res = self.fetch_batch([entity], bronze_dir=bronze_dir, run_id=run_id)
        except Exception as exc:
            return FetchPageResult(
                provider=self.provider_name,
                entity_id=entity["entity_id"],
                posts=[],
                credits_used=0.0,
                error=str(exc),
            )
        if batch_res.failed_entities and not batch_res.posts:
            return FetchPageResult(
                provider=self.provider_name,
                entity_id=entity["entity_id"],
                posts=[],
                credits_used=batch_res.credits_used,
                raw_json_path=batch_res.raw_json_path,
                error=batch_res.failed_entities[0]["error"],
            )
        posts = batch_res.posts[:max_posts] if max_posts > 0 else batch_res.posts
        return FetchPageResult(
            provider=self.provider_name,
            entity_id=entity["entity_id"],
            posts=posts,
            credits_used=batch_res.credits_used,
            raw_json_path=batch_res.raw_json_path,
        )
