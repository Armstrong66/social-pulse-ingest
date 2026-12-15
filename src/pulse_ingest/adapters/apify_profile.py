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


class ApifyProfileAdapter:
    """Cookieless Apify profile/company feed adapter (`harvestapi~linkedin-profile-posts`)."""

    provider_name = "apify"
    actor_id = "harvestapi~linkedin-profile-posts"
    base_url = "https://api.apify.com/v2"

    def __init__(self, api_token: str | None = None) -> None:
        self.api_token = api_token if api_token is not None else os.getenv("APIFY_TOKEN", "")

    def is_configured(self) -> bool:
        return bool(self.api_token) and self.api_token != "YOUR_APIFY_TOKEN"

    @retry(
        retry=retry_if_exception_type(httpx.HTTPError),
        stop=stop_after_attempt(2),
        wait=wait_exponential(multiplier=1, min=1, max=4),
        reraise=True,
    )
    def _run_actor(self, payload: dict) -> list[dict]:
        headers = {"Authorization": f"Bearer {self.api_token}"}
        with httpx.Client(timeout=180.0) as client:
            run_resp = client.post(
                f"{self.base_url}/acts/{self.actor_id}/runs",
                headers=headers,
                params={"waitForFinish": 150},
                json=payload,
            )
            run_resp.raise_for_status()
            run_data = run_resp.json().get("data", {})
            dataset_id = run_data.get("defaultDatasetId", "")
            if not dataset_id:
                return []
            items_resp = client.get(
                f"{self.base_url}/datasets/{dataset_id}/items",
                headers=headers,
                params={"clean": "true"},
            )
            items_resp.raise_for_status()
            data = items_resp.json()
            return data if isinstance(data, list) else []

    def fetch_page(
        self,
        entity: dict,
        cursor: str = "",
        max_posts: int = 20,
        bronze_dir: Path | None = None,
        run_id: str = "",
    ) -> FetchPageResult:
        entity_id = entity["entity_id"]
        payload = {
            "targetUrls": [entity["profile_url"]],
            "maxPosts": max_posts,
            "includeQuotePosts": True,
        }
        try:
            raw_items = self._run_actor(payload)
        except Exception as exc:
            return FetchPageResult(
                provider=self.provider_name,
                entity_id=entity_id,
                posts=[],
                credits_used=0.0,
                error=str(exc),
            )

        raw_path = save_raw_bronze_json(
            bronze_dir, self.provider_name, run_id, entity_id, raw_items
        )
        posts: list[NormalizedRawPost] = []
        for item in raw_items:
            if not isinstance(item, dict) or item.get("error"):
                continue
            post_url = canonical_url(item.get("linkedinUrl") or item.get("url") or "")
            post_id = extract_post_id(post_url, item.get("id") or "")
            text = str(item.get("content") or item.get("text") or "").strip()
            author = item.get("author") if isinstance(item.get("author"), dict) else {}
            eng = item.get("engagement") if isinstance(item.get("engagement"), dict) else {}
            posted_at = item.get("postedAt") if isinstance(item.get("postedAt"), dict) else {}

            posts.append(
                NormalizedRawPost(
                    post_id=post_id,
                    post_url=post_url,
                    entity_id=entity_id,
                    platform="linkedin",
                    api_published_at=str(posted_at.get("date") or item.get("postedAt") or ""),
                    post_type="original",
                    author_name=str(author.get("name") or entity.get("display_name") or ""),
                    author_profile_url=canonical_url(author.get("linkedinUrl") or entity["profile_url"]),
                    author_headline=str(author.get("info") or entity.get("headline") or ""),
                    full_text=text,
                    reactions=safe_int(eng.get("likes") or item.get("likes")),
                    comments=safe_int(eng.get("comments") or item.get("comments")),
                    reposts=safe_int(eng.get("shares") or item.get("shares")),
                    is_pinned=bool(item.get("isPinned")),
                    is_truncated=looks_truncated(text),
                    raw_payload=item,
                )
            )

        return FetchPageResult(
            provider=self.provider_name,
            entity_id=entity_id,
            posts=posts,
            credits_used=float(len(posts)),
            raw_json_path=raw_path,
        )
