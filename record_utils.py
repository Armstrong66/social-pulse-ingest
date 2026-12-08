import json
import os
import re
import tempfile
import time
from pathlib import Path
from urllib.parse import urlsplit

POST_ID_URL_PATTERN = re.compile(r"(?:activity|ugcPost|share)-(\d+)", re.IGNORECASE)
POST_ID_RAW_PATTERN = re.compile(
    r"(?:(?:activity|ugcPost|share):)?(\d+)", re.IGNORECASE
)
COUNTRY_SUBDOMAIN_PATTERN = re.compile(r"^(?:www|[a-z]{2})\.linkedin\.com$")


def canonical_url(url: object) -> str:
    """Normalize a URL by removing query params, trailing slashes, and LinkedIn subdomains."""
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


def first_value(
    record: dict, keys: tuple[str, ...], default: object = ""
) -> object:
    """Return the first non-empty, non-None value for the given keys in a dict."""
    for key in keys:
        value = record.get(key)
        if value is not None and value != "":
            return value
    return default


def extract_post_id(post_url: str, raw_id: object = "") -> str:
    """Extract a numeric LinkedIn post ID from a URL or raw ID field."""
    match = POST_ID_URL_PATTERN.search(post_url)
    if match:
        return match.group(1)

    if raw_id is not None and raw_id != "":
        id_text = str(raw_id).strip()
        id_match = POST_ID_RAW_PATTERN.search(id_text)
        if id_match:
            return id_match.group(1)
        if id_text:
            return id_text

    return post_url


def atomic_write_text(
    path: Path, content: str, encoding: str = "utf-8"
) -> None:
    """Write text to a file atomically via a temporary file in the target directory."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            dir=path.parent,
            prefix=f".{path.stem}_",
            suffix=".tmp",
            delete=False,
            encoding=encoding,
            newline="",
        ) as tmp_file:
            tmp_path = tmp_file.name
            tmp_file.write(content)
        for attempt in range(4):
            try:
                os.replace(tmp_path, path)
                break
            except PermissionError:
                if attempt == 3:
                    raise PermissionError(
                        f"Cannot overwrite '{path}' because it is locked by another "
                        "process (for example, open in Excel or a preview pane). "
                        "Close the file and re-run."
                    )
                time.sleep(0.25)
    except BaseException:
        if tmp_path and os.path.exists(tmp_path):
            os.unlink(tmp_path)
        raise


def write_csv_with_fallback(path: Path, content: str, encoding: str = "utf-8") -> Path:
    """Write CSV atomically; if target is locked, write to `<name>.pending.csv` and return that path."""
    pending_path = path.with_suffix(".pending.csv")
    try:
        atomic_write_text(path, content, encoding=encoding)
        if pending_path.exists():
            pending_path.unlink()
        return path
    except PermissionError:
        atomic_write_text(pending_path, content, encoding=encoding)
        return pending_path


def read_json_records(path: Path) -> list[dict]:
    """Read a JSON array of records from disk, returning [] if the file does not exist."""
    if not path.exists():
        return []
    with path.open(encoding="utf-8-sig") as file:
        records = json.load(file)
    if not isinstance(records, list):
        raise RuntimeError(f"{path.name} must contain a JSON array.")
    return records


def write_json_records(path: Path, records: list[dict]) -> None:
    """Atomically write a list of records as formatted UTF-8 JSON."""
    atomic_write_text(
        path,
        json.dumps(records, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )


def _merge_record_fields(existing: dict, incoming: dict) -> dict:
    """Merge two records, preserving existing non-empty fields when incoming values are empty/None."""
    merged = {**existing}
    for key, value in incoming.items():
        if value is not None and value != "":
            merged[key] = value
        elif key not in merged:
            merged[key] = value
    return merged


def _merge_provenance(existing: dict, incoming: dict) -> dict:
    merged = _merge_record_fields(existing, incoming)
    for plural, singular in (
        ("search_queries", "search_query"),
        ("search_windows", "search_window"),
    ):
        values = []
        for record in (existing, incoming):
            candidates = record.get(plural, [])
            if isinstance(candidates, str):
                candidates = [candidates]
            if isinstance(candidates, list):
                values.extend(candidates)
            value = record.get(singular)
            if value:
                values.append(value)
        unique_values = list(dict.fromkeys(value for value in values if value))
        if unique_values:
            merged[plural] = unique_values
    return merged


def merge_records_by_url(
    existing_records: list[dict],
    incoming_records: list[dict],
    *,
    merge_provenance: bool = False,
) -> tuple[list[dict], dict[str, int]]:
    """Merge existing and incoming records keyed by canonical URL, returning (merged, stats)."""
    merged: list[dict] = []
    positions: dict[str, int] = {}
    existing_keys: set[str] = set()
    duplicate_existing = 0
    duplicate_incoming = 0
    overlap_keys: set[str] = set()
    incoming_keys: set[str] = set()

    def _combine(current: dict, new: dict) -> dict:
        if merge_provenance:
            return _merge_provenance(current, new)
        return _merge_record_fields(current, new)

    for record in existing_records:
        key = canonical_url(record.get("url"))
        if not key:
            merged.append(record)
            continue
        if key in positions:
            duplicate_existing += 1
            index = positions[key]
            merged[index] = _combine(merged[index], record)
            continue
        positions[key] = len(merged)
        existing_keys.add(key)
        merged.append(record)

    for record in incoming_records:
        key = canonical_url(record.get("url"))
        if not key:
            merged.append(record)
            continue
        if key in incoming_keys:
            duplicate_incoming += 1
        incoming_keys.add(key)

        if key in existing_keys:
            overlap_keys.add(key)
        if key in positions:
            index = positions[key]
            merged[index] = _combine(merged[index], record)
            continue

        positions[key] = len(merged)
        merged.append(record)

    stats = {
        "duplicate_existing": duplicate_existing,
        "duplicate_incoming": duplicate_incoming,
        "overlap_existing": len(overlap_keys),
        "unique_total": len(merged),
    }
    return merged, stats
