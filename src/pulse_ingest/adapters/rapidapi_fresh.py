import os
from pathlib import Path
from urllib.parse import urlsplit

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


def _extract_slug(profile_url: str) -> str:
    parts = [seg for seg in urlsplit(canonical_url(profile_url)).path.split("/") if seg]
    return parts[1] if len(parts) >= 2 else (parts[0] if parts else "")


class RapidAPIFreshAdapter:
    """Configurable RapidAPI LinkedIn adapter (supports Real-Time LinkedIn Scraper & Fresh LinkedIn)."""

    provider_name = "rapidapi"

    def __init__(
        self,
        api_key: str | None = None,
        host: str | None = None,
        profile_endpoint: str | None = None,
        company_endpoint: str | None = None,
        param_mode: str | None = None,
    ) -> None:
        self.api_key = api_key if api_key is not None else os.getenv("RAPIDAPI_KEY", "")
        self.host = (
            host
            or os.getenv("RAPIDAPI_HOST", "")
            or "real-time-linkedin-scraper.p.rapidapi.com"
        )
        is_fresh = "fresh-linkedin" in self.host
        self.profile_endpoint = (
            profile_endpoint
            or os.getenv("RAPIDAPI_PROFILE_ENDPOINT", "")
            or ("/get-profile-posts" if is_fresh else "/profile-posts")
        )
        self.company_endpoint = (
            company_endpoint
            or os.getenv("RAPIDAPI_COMPANY_ENDPOINT", "")
            or ("/get-company-posts" if is_fresh else "/company-posts")
        )
        self.param_mode = (
            param_mode
            or os.getenv("RAPIDAPI_PARAM_MODE", "")
            or ("url" if is_fresh else "username")
        )

    def is_configured(self) -> bool:
        return bool(self.api_key) and self.api_key != "YOUR_RAPIDAPI_KEY"

    @retry(
        retry=retry_if_exception_type(httpx.HTTPError),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1.5, min=2, max=6),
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
        endpoint = self.company_endpoint if entity_type == "company" else self.profile_endpoint

        if self.param_mode == "username":
            params: dict = {"username": _extract_slug(entity["profile_url"])}
            if cursor:
                params["paginationToken"] = cursor
        else:
            params = {"linkedin_url": entity["profile_url"], "type": "posts"}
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
        raw_items = (
            data
            if isinstance(data, list)
            else data.get("data") or data.get("posts") or data.get("items") or []
        )
        next_cursor = (
            str(data.get("pagination_token") or data.get("paginationToken") or "")
            if isinstance(data, dict)
            else ""
        )

        posts: list[NormalizedRawPost] = []
        for item in raw_items[:max_posts] if max_posts > 0 else raw_items:
            if not isinstance(item, dict):
                continue
            post_url = canonical_url(item.get("post_url") or item.get("url") or "")
            post_id = extract_post_id(post_url, item.get("urn") or item.get("id") or "")
            text = str(item.get("text") or item.get("commentary") or "").strip()
            reshared = item.get("reshared_post") if isinstance(item.get("reshared_post"), dict) else {}
            is_repost = bool(reshared or item.get("reposted") or item.get("isRepost"))
            orig_text = str(reshared.get("text") or "").strip()
            full_text = orig_text if (is_repost and orig_text) else text
            repost_thoughts = text if (is_repost and orig_text and text != orig_text) else ""
            poster = (
                item.get("poster")
                if isinstance(item.get("poster"), dict)
                else (item.get("author") if isinstance(item.get("author"), dict) else {})
            )

            posts.append(
                NormalizedRawPost(
                    post_id=post_id,
                    post_url=post_url,
                    entity_id=entity_id,
                    platform="linkedin",
                    api_published_at=str(
                        item.get("posted") or item.get("postedDate") or item.get("time") or ""
                    ),
                    post_type="repost_with_thoughts" if repost_thoughts else ("pure_repost" if is_repost else "original"),
                    original_post_id=extract_post_id("", reshared.get("urn") or ""),
                    original_author_url=canonical_url(reshared.get("author_url") or ""),
                    author_name=str(poster.get("name") or entity.get("display_name") or ""),
                    author_profile_url=entity["profile_url"],
                    author_headline=str(poster.get("headline") or entity.get("headline") or ""),
                    full_text=full_text,
                    repost_thoughts=repost_thoughts,
                    reactions=safe_int(
                        item.get("num_likes") or item.get("num_reactions") or item.get("likeCount")
                    ),
                    comments=safe_int(item.get("num_comments") or item.get("commentsCount")),
                    reposts=safe_int(item.get("num_reposts") or item.get("repostsCount")),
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
