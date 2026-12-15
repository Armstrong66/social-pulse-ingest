import os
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
from pulse_ingest.core.urls import canonical_url, extract_post_id


def _sum_datamagnet_reactions(item: dict) -> int:
    reactions = item.get("reactions")
    if isinstance(reactions, list):
        return sum(safe_int(r.get("count")) for r in reactions if isinstance(r, dict))
    return safe_int(item.get("likes") or reactions)


class DatamagnetAdapter:
    """Cookieless Datamagnet API adapter (/api/v1/company/posts & /api/v1/person)."""

    provider_name = "datamagnet"
    base_url = "https://api.datamagnet.co/api/v1"

    def __init__(self, api_key: str | None = None) -> None:
        self.api_key = api_key if api_key is not None else os.getenv("DATAMAGNET_API_KEY", "")

    def is_configured(self) -> bool:
        return bool(self.api_key) and self.api_key != "YOUR_DATAMAGNET_API_KEY"

    @retry(
        retry=retry_if_exception_type(httpx.HTTPError),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=1, max=4),
        reraise=True,
    )
    def _post(self, endpoint: str, payload: dict) -> dict | list:
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }
        with httpx.Client(timeout=45.0) as client:
            resp = client.post(f"{self.base_url}{endpoint}", headers=headers, json=payload)
            resp.raise_for_status()
            return resp.json()

    def fetch_page(
        self,
        entity: dict,
        cursor: str = "",
        max_posts: int = 20,
        bronze_dir: Path | None = None,
        run_id: str = "",
    ) -> FetchPageResult:
        entity_id = entity["entity_id"]
        entity_type = entity.get("entity_type", "person")
        endpoint = "/company/posts" if entity_type == "company" else "/person"
        payload: dict = {"url": entity["profile_url"]}
        if cursor:
            payload["cursor"] = cursor

        try:
            data = self._post(endpoint, payload)
        except Exception as exc:
            return FetchPageResult(
                provider=self.provider_name,
                entity_id=entity_id,
                posts=[],
                credits_used=0.0,
                error=str(exc),
            )

        raw_path = save_raw_bronze_json(bronze_dir, self.provider_name, run_id, entity_id, data)
        raw_items: list = []
        next_cursor = ""
        credits = 1.0

        if isinstance(data, list):
            raw_items = data
        elif isinstance(data, dict):
            credits = float(data.get("credit_used", 1.0))
            next_cursor = str(data.get("cursor") or data.get("next_cursor") or "")
            msg = data.get("message")
            if isinstance(msg, list):
                raw_items = msg
            elif isinstance(msg, dict) and isinstance(msg.get("updates"), list):
                raw_items = msg.get("updates") or []
            else:
                raw_items = data.get("posts") or data.get("activities") or data.get("data") or []

        posts: list[NormalizedRawPost] = []
        for item in raw_items[:max_posts] if max_posts > 0 else raw_items:
            if not isinstance(item, dict):
                continue
            post_url = canonical_url(item.get("url") or item.get("post_url") or item.get("link") or "")
            post_id = extract_post_id(
                post_url, item.get("urn") or item.get("id") or item.get("post_id") or ""
            )
            text = str(item.get("text") or item.get("full_text") or item.get("commentary") or "").strip()
            shared = item.get("shared_post") if isinstance(item.get("shared_post"), dict) else {}
            orig = item.get("original_post") if isinstance(item.get("original_post"), dict) else shared
            is_repost = bool(
                item.get("is_repost")
                or item.get("reposted")
                or item.get("original_post_urn")
                or orig
            )
            orig_text = str(orig.get("text") or "").strip()
            full_text = orig_text if (is_repost and orig_text) else text
            repost_thoughts = text if (is_repost and orig_text and text != orig_text) else ""
            author = item.get("author") if isinstance(item.get("author"), dict) else {}

            posts.append(
                NormalizedRawPost(
                    post_id=post_id,
                    post_url=post_url,
                    entity_id=entity_id,
                    platform="linkedin",
                    api_published_at=str(
                        item.get("created_at") or item.get("published_at") or item.get("date") or ""
                    ),
                    post_type=(
                        "repost_with_thoughts"
                        if repost_thoughts
                        else ("pure_repost" if is_repost else "original")
                    ),
                    original_post_id=extract_post_id(
                        item.get("original_post_url") or "",
                        item.get("original_post_urn") or orig.get("id") or "",
                    ),
                    original_author_url=canonical_url(
                        orig.get("author_url") or item.get("original_post_url") or ""
                    ),
                    author_name=str(
                        author.get("name") or item.get("author_name") or entity.get("display_name") or ""
                    ),
                    author_profile_url=canonical_url(author.get("url") or entity["profile_url"]),
                    author_headline=str(
                        item.get("author_headline") or entity.get("headline") or ""
                    ),
                    full_text=full_text,
                    repost_thoughts=repost_thoughts,
                    reactions=_sum_datamagnet_reactions(item),
                    comments=safe_int(item.get("comments")),
                    reposts=safe_int(item.get("shares") or item.get("reposts")),
                    is_pinned=bool(item.get("is_pinned")),
                    is_truncated=looks_truncated(full_text),
                    raw_payload=item,
                )
            )

        return FetchPageResult(
            provider=self.provider_name,
            entity_id=entity_id,
            posts=posts,
            next_cursor=next_cursor,
            credits_used=credits,
            raw_json_path=raw_path,
        )
