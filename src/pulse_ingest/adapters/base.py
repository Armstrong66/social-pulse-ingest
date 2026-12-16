import hashlib
import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol

import httpx


@dataclass
class NormalizedRawPost:
    """Provider-agnostic Bronze post DTO preserving raw & author snapshot fields."""

    post_id: str
    post_url: str
    entity_id: str
    platform: str = "linkedin"
    api_published_at: str = ""
    post_type: str = "original"
    original_post_id: str = ""
    original_author_url: str = ""
    author_name: str = ""
    author_profile_url: str = ""
    author_headline: str = ""
    full_text: str = ""
    repost_thoughts: str = ""
    reactions: int = 0
    comments: int = 0
    reposts: int = 0
    is_pinned: bool = False
    is_truncated: bool = False
    raw_payload: dict = field(default_factory=dict)


@dataclass
class FetchPageResult:
    """Standardized response returned by every profile/company feed adapter."""

    provider: str
    entity_id: str
    posts: list[NormalizedRawPost]
    next_cursor: str = ""
    credits_used: float = 1.0
    raw_json_path: str = ""
    error: str = ""


class BaseProfileAdapter(Protocol):
    provider_name: str

    def is_configured(self) -> bool: ...

    def fetch_page(
        self,
        entity: dict,
        cursor: str = "",
        max_posts: int = 20,
        bronze_dir: Path | None = None,
        run_id: str = "",
    ) -> FetchPageResult: ...


def save_raw_bronze_json(
    bronze_dir: Path | None,
    provider: str,
    run_id: str,
    entity_id: str,
    payload: object,
) -> str:
    """Persist untouched API JSON response to Bronze before parsing."""
    if bronze_dir is None:
        return ""
    safe_entity = re.sub(r"[^a-zA-Z0-9._-]", "_", entity_id).strip("_") or "entity"
    if len(safe_entity) > 80:
        digest = hashlib.sha256(entity_id.encode("utf-8")).hexdigest()[:10]
        safe_entity = f"{safe_entity[:64]}_{digest}"
    target_dir = bronze_dir / "raw_responses" / provider / (run_id or "manual")
    target_dir.mkdir(parents=True, exist_ok=True)
    target_path = target_dir / f"{safe_entity}.json"
    target_path.write_text(
        json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    return str(target_path)


def safe_int(value: object) -> int:
    if isinstance(value, dict):
        return sum(safe_int(v) for v in value.values())
    if isinstance(value, list):
        return len(value)
    if value is None or value == "":
        return 0
    try:
        return max(0, int(float(str(value).replace(",", ""))))
    except (TypeError, ValueError, OverflowError):
        return 0


def looks_truncated(text: str) -> bool:
    stripped = (text or "").strip().lower()
    return stripped.endswith("...") or stripped.endswith("…see more") or stripped.endswith("see more")


def is_quota_error(error_msg: str) -> bool:
    """Detect HTTP 402/403/429 or explicit quota/credit exhaustion messages."""
    low = (error_msg or "").lower()
    if re.search(r"(?:http\s+|client error\s+'|status\s+)(?:402|403|429)\b", low):
        return True
    return any(
        token in low
        for token in (
            "payment required",
            "quota",
            "credit",
            "limit exceeded",
            "insufficient",
            "too many requests",
            "usage limit",
        )
    )


def redact_secrets(text: str) -> str:
    """Redact api_key/token query parameters from logged URLs and error strings."""
    return re.sub(
        r"([?&](?:api_key|apikey|token|key)=)[^&\s'\"]+",
        r"\1<REDACTED>",
        text or "",
        flags=re.IGNORECASE,
    )


def format_http_error(exc: Exception) -> str:
    """Format HTTPStatusError with status, redacted URL, and server error body."""
    if isinstance(exc, httpx.HTTPStatusError):
        body = (exc.response.text or "").strip().replace("\n", " ")[:300]
        url = redact_secrets(str(exc.request.url))
        return f"HTTP {exc.response.status_code} for {url}: {body}"
    return redact_secrets(str(exc))


def is_auth_or_config_error(error_msg: str) -> bool:
    """Detect wrong/invalid API keys, missing auth, or malformed endpoint/payload config."""
    low = (error_msg or "").lower()
    return any(
        token in low
        for token in (
            "http 401",
            "401 unauthorized",
            "invalid api key",
            "invalid_api_key",
            "invalid token",
            "unauthorized",
            "authentication",
            "invalid_request",
            "missing required field",
            "do not have access to this api",
        )
    )
