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


class RapidAPIFreshAdapter:
    """Cookieless RapidAPI Fresh LinkedIn Profile Data adapter (/get-profile-posts)."""

    provider_name = "rapidapi"
    host = "fresh-linkedin-profile-data.p.rapidapi.com"

    def __init__(self, api_key: str | None = None) -> None:
        self.api_key = api_key if api_key is not None else os.getenv("RAPIDAPI_KEY", "")

    def is_configured(self) -> bool:
        return bool(self.api_key) and self.api_key != "YOUR_RAPIDAPI_KEY"

    @retry(
        retry=retry_if_exception_type(httpx.HTTPError),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=1, max=4),
        reraise=True,
    )
    def _get(self, endpoint: str, params: dict) -> dict:
        headers = {
            "x-rapidapi-key": self.api_key,
            "x-rapidapi-host": self.host,
        }
        with httpx.Client(timeout=45.0) as client:
            resp = client.get(f"https://{self.host}{endpoint}", headers=headers, params=params)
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
        endpoint = "/get-company-posts" if entity_type == "company" else "/get-profile-posts"
        params: dict = {"linkedin_url": entity["profile_url"], "type": "posts"}
        if cursor:
            params["pagination_token"] = cursor

        try:
            data = self._get(endpoint, params)
        except Exception as exc:
            return FetchPageResult(
                provider=self.provider_name,
                entity_id=entity_id,
                posts=[],
                credits_used=0.0,
                error=str(exc),
            )

        raw_path = save_raw_bronze_json(bronze_dir, self.provider_name, run_id, entity_id, data)
        raw_items = data.get("data") or []
        next_cursor = str(data.get("pagination_token") or "")

        posts: list[NormalizedRawPost] = []
        for item in raw_items[:max_posts] if max_posts > 0 else raw_items:
            if not isinstance(item, dict):
                continue
            post_url = canonical_url(item.get("post_url") or item.get("url") or "")
            post_id = extract_post_id(post_url, item.get("urn") or item.get("id") or "")
            text = str(item.get("text") or "").strip()
            reshared = item.get("reshared_post") if isinstance(item.get("reshared_post"), dict) else {}
            is_repost = bool(reshared or item.get("reposted"))
            orig_text = str(reshared.get("text") or "").strip()
            full_text = orig_text if (is_repost and orig_text) else text
            repost_thoughts = text if (is_repost and orig_text and text != orig_text) else ""
            poster = item.get("poster") if isinstance(item.get("poster"), dict) else {}

            posts.append(
                NormalizedRawPost(
                    post_id=post_id,
                    post_url=post_url,
                    entity_id=entity_id,
                    platform="linkedin",
                    api_published_at=str(item.get("posted") or item.get("time") or ""),
                    post_type="repost_with_thoughts" if repost_thoughts else ("pure_repost" if is_repost else "original"),
                    original_post_id=extract_post_id("", reshared.get("urn") or ""),
                    original_author_url=canonical_url(reshared.get("author_url") or ""),
                    author_name=str(poster.get("name") or entity.get("display_name") or ""),
                    author_profile_url=entity["profile_url"],
                    author_headline=str(poster.get("headline") or entity.get("headline") or ""),
                    full_text=full_text,
                    repost_thoughts=repost_thoughts,
                    reactions=safe_int(item.get("num_likes") or item.get("num_reactions")),
                    comments=safe_int(item.get("num_comments")),
                    reposts=safe_int(item.get("num_reposts")),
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
            credits_used=1.0,
            raw_json_path=raw_path,
        )
