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


class LinkedInScraperApiAdapter:
    """Isolated one-time burst adapter for linkedinscraperapi.com (/api/v1/linkedin/post)."""

    provider_name = "linkedin_scraper_api"
    branch = "burst"
    endpoint = "https://api.linkedinscraperapi.com/api/v1/linkedin/post"

    def __init__(self, api_key: str | None = None) -> None:
        self.api_key = (
            api_key if api_key is not None else os.getenv("LINKEDIN_SCRAPER_API_KEY", "")
        )

    def is_configured(self) -> bool:
        return bool(self.api_key) and self.api_key != "YOUR_LINKEDIN_SCRAPER_API_KEY"

    @retry(
        retry=retry_if_exception_type(httpx.TransportError),
        stop=stop_after_attempt(2),
        wait=wait_exponential(multiplier=1, min=1, max=4),
        reraise=True,
    )
    def _get_post(self, client: httpx.Client, post_url: str) -> dict:
        resp = client.get(
            self.endpoint,
            params={"url": post_url, "api_key": self.api_key},
        )
        try:
            resp.raise_for_status()
        except httpx.HTTPStatusError as exc:
            raise RuntimeError(format_http_error(exc)) from exc
        data = resp.json()
        return data if isinstance(data, dict) else {}

    def fetch_post(
        self,
        post_url: str,
        *,
        bronze_dir: Path | None = None,
        run_id: str = "",
    ) -> tuple[NormalizedRawPost | None, str]:
        with httpx.Client(timeout=45.0) as client:
            raw = self._get_post(client, post_url)

        payload = raw.get("data") if isinstance(raw.get("data"), dict) else raw
        norm_post_url = canonical_url(payload.get("url") or payload.get("post_url") or post_url)
        post_id = extract_post_id(norm_post_url, payload.get("id") or payload.get("post_id") or "")
        if not post_id:
            return None, ""

        raw_path = save_raw_bronze_json(
            bronze_dir, self.provider_name, run_id, f"post_{post_id}", raw
        )
        author = payload.get("author") if isinstance(payload.get("author"), dict) else {}
        author_url = canonical_url(
            author.get("profile_url")
            or author.get("url")
            or payload.get("author_profile_url")
            or ""
        )
        entity_id = extract_entity_id(author_url or norm_post_url)
        text = str(payload.get("text") or payload.get("content") or payload.get("post_text") or "").strip()
        engagement = payload.get("engagement") if isinstance(payload.get("engagement"), dict) else {}

        post = NormalizedRawPost(
            post_id=post_id,
            post_url=norm_post_url,
            entity_id=entity_id,
            platform="linkedin",
            api_published_at=str(payload.get("published_at") or payload.get("date_posted") or ""),
            post_type="original",
            author_name=str(author.get("name") or payload.get("author_name") or ""),
            author_profile_url=author_url,
            author_headline=str(author.get("headline") or payload.get("author_headline") or ""),
            full_text=text,
            reactions=safe_int(
                engagement.get("likes") or payload.get("likes") or payload.get("reactions")
            ),
            comments=safe_int(engagement.get("comments") or payload.get("comments")),
            reposts=safe_int(
                engagement.get("shares") or payload.get("reposts") or payload.get("shares")
            ),
            is_truncated=looks_truncated(text),
            raw_payload=raw,
        )
        return post, raw_path
