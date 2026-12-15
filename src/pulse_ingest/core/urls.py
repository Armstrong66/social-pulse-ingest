import hashlib
import re
import unicodedata
from urllib.parse import urlsplit

POST_ID_URL_PATTERN = re.compile(r"(?:activity|ugcPost|share)[-_:](\d+)", re.IGNORECASE)
POST_ID_RAW_PATTERN = re.compile(
    r"(?:(?:activity|ugcPost|share):)?(\d+)", re.IGNORECASE
)
COUNTRY_SUBDOMAIN_PATTERN = re.compile(r"^(?:www|[a-z]{2})\.linkedin\.com$")
ZERO_WIDTH = dict.fromkeys(map(ord, "\u200b\u200c\u200d\ufeff"), None)


def canonical_url(url: object) -> str:
    """Normalize URLs by stripping query strings, trailing slashes, and LinkedIn subdomains."""
    if not isinstance(url, str) or not url.strip():
        return ""
    value = url.strip()
    try:
        parts = urlsplit(value)
    except ValueError:
        return value.split("?", 1)[0].rstrip("/").lower()

    if not parts.netloc:
        return value.split("?", 1)[0].rstrip("/").lower()

    host = (parts.hostname or "").lower()
    if COUNTRY_SUBDOMAIN_PATTERN.match(host):
        host = "linkedin.com"
    elif host.startswith("www."):
        host = host[4:]

    path = parts.path.rstrip("/").lower()
    return f"https://{host}{path}"


def extract_entity_id(profile_url: str) -> str:
    """Derive a stable slug ID like `in:henryhund` or `company:clay-hq` from a LinkedIn URL."""
    norm = canonical_url(profile_url)
    parts = urlsplit(norm)
    segments = [seg for seg in parts.path.split("/") if seg]
    if len(segments) >= 2 and segments[0] in {"in", "company"}:
        return f"{segments[0]}:{segments[1]}"
    return norm


def extract_post_id(post_url: str, raw_id: object = "") -> str:
    """Extract numeric LinkedIn post ID from URL or raw URN/ID."""
    match = POST_ID_URL_PATTERN.search(post_url or "")
    if match:
        return match.group(1)
    if raw_id is not None and raw_id != "":
        text = str(raw_id).strip()
        id_match = POST_ID_RAW_PATTERN.search(text)
        if id_match:
            return id_match.group(1)
        if text:
            return text
    return post_url


def normalize_nfkc(value: object) -> str:
    """NFKC-normalize text (folding stylized bold/italic Unicode) and clean whitespace."""
    if not isinstance(value, str):
        return ""
    cleaned = unicodedata.normalize("NFKC", value.translate(ZERO_WIDTH))
    cleaned = cleaned.replace("\r\n", "\n").replace("\r", "\n")
    cleaned = cleaned.replace("\u2028", "\n").replace("\u2029", "\n")
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    lines = [re.sub(r"[^\S\n]+", " ", line).strip() for line in cleaned.split("\n")]
    return "\n".join(lines).strip()


def compute_content_hash(author_slug: str, text: str) -> str:
    """Compute a secondary fingerprint from normalized author slug + leading 150 chars."""
    prefix = normalize_nfkc(text).lower()[:150]
    payload = f"{author_slug.lower().strip()}::{prefix}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()
