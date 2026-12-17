import os
from pathlib import Path

import httpx
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from pulse_ingest.adapters.base import (
    NormalizedRawPost,
    format_http_error,
    looks_truncated,
    safe_int,
    save_raw_bronze_json,
)
from pulse_ingest.core.urls import canonical_url, extract_entity_id, extract_post_id

DEFAULT_CRUSTDATA_KEYWORDS = (
    "AI agents B2B",
    "agentic AI enterprise",
    "GTM automation AI",
    "revenue intelligence AI",
)


class CrustdataPostAdapter:
    """Isolated one-time burst adapter for Crustdata Social Post / Screener API."""

    provider_name = "crustdata"
    branch = "burst"
    social_search_url = "https://api.crustdata.com/social_post/search"
    legacy_search_url = "https://api.crustdata.com/screener/linkedin_posts/keyword_search"

    def __init__(self, api_key: str | None = None) -> None:
        self.api_key = api_key if api_key is not None else os.getenv("CRUSTDATA_API_KEY", "")

    def is_configured(self) -> bool:
        return bool(self.api_key) and self.api_key != "YOUR_CRUSTDATA_API_KEY"

    @retry(
        retry=retry_if_exception_type(httpx.TransportError),
        stop=stop_after_attempt(2),
        wait=wait_exponential(multiplier=1, min=1, max=4),
        reraise=True,
    )
    def _search_keyword(
        self, client: httpx.Client, keyword: str, limit: int, page: int, since_date: str = ""
    ) -> list[dict]:
        conditions = [{"field": "text", "type": "[.]", "value": keyword}]
        if since_date:
            conditions.append({"field": "date_posted", "type": ">", "value": since_date})
        resp = client.post(
            self.social_search_url,
            headers={
                "Authorization": f"Bearer {self.api_key}",
                "x-api-version": "2025-11-01",
                "Content-Type": "application/json",
            },
            json={
                "filters": {
                    "op": "and",
                    "conditions": conditions,
                },
                "limit": limit,
                "sorts": [{"field": "date_posted", "order": "desc"}],
                "fields": [
                    "share_urn",
                    "share_url",
                    "text",
                    "post_type",
                    "actor",
                    "date_posted",
                    "engagement",
                ],
            },
        )
        if resp.status_code in {404, 405}:
            resp = client.get(
                self.legacy_search_url,
                headers={"Authorization": f"Token {self.api_key}"},
                params={"keyword": keyword, "page": page, "limit": limit, "sort_by": "date"},
            )
        try:
            resp.raise_for_status()
        except httpx.HTTPStatusError as exc:
            raise RuntimeError(format_http_error(exc)) from exc
        data = resp.json()
        if isinstance(data, list):
            return data
        if isinstance(data, dict):
            return data.get("posts") or data.get("data") or data.get("results") or []
        return []

    def fetch_keyword_posts(
        self,
        keyword: str,
        *,
        limit: int = 20,
        page: int = 1,
        since_date: str = "",
        bronze_dir: Path | None = None,
        run_id: str = "",
    ) -> tuple[list[NormalizedRawPost], str]:
        with httpx.Client(timeout=60.0) as client:
            raw_items = self._search_keyword(
                client, keyword, limit=limit, page=page, since_date=since_date
            )

        raw_path = save_raw_bronze_json(
            bronze_dir, self.provider_name, run_id, f"kw_{keyword[:30]}_p{page}", raw_items
        )
        posts: list[NormalizedRawPost] = []
        for item in raw_items:
            if not isinstance(item, dict):
                continue
            post_url = canonical_url(item.get("share_url") or item.get("url") or item.get("post_url") or "")
            post_id = extract_post_id(
                post_url, item.get("share_urn") or item.get("backend_urn") or item.get("id") or ""
            )
            if not post_id:
                continue
            actor = item.get("actor") if isinstance(item.get("actor"), dict) else {}
            author_url = canonical_url(
                actor.get("linkedin_url") or actor.get("profile_url") or item.get("actor_url") or ""
            )
            entity_id = extract_entity_id(author_url or post_url)
            text = str(item.get("text") or item.get("content") or "").strip()
            eng = item.get("engagement") if isinstance(item.get("engagement"), dict) else {}
            posts.append(
                NormalizedRawPost(
                    post_id=post_id,
                    post_url=post_url,
                    entity_id=entity_id,
                    platform="linkedin",
                    api_published_at=str(item.get("date_posted") or item.get("posted_at") or ""),
                    post_type=str(item.get("post_type") or "original"),
                    author_name=str(actor.get("name") or item.get("actor_name") or ""),
                    author_profile_url=author_url,
                    author_headline=str(actor.get("headline") or item.get("actor_headline") or ""),
                    full_text=text,
                    reactions=safe_int(
                        eng.get("total_likes") or item.get("total_reactions") or item.get("likes") or item.get("reactions")
                    ),
                    comments=safe_int(eng.get("total_comments") or item.get("total_comments") or item.get("comments")),
                    reposts=safe_int(eng.get("total_shares") or item.get("num_shares") or item.get("reposts") or item.get("shares")),
                    is_truncated=looks_truncated(text),
                    raw_payload=item,
                )
            )
        return posts, raw_path
