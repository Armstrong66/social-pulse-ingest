from urllib.parse import urlsplit


def canonical_url(url: object) -> str:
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
    if host.startswith("www."):
        host = host[4:]
    path = parts.path.rstrip("/")
    return f"https://{host}{path}"


def _merge_provenance(existing: dict, incoming: dict) -> dict:
    merged = {**existing, **incoming}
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
    merged = []
    positions = {}
    existing_keys = set()
    duplicate_existing = 0
    duplicate_incoming = 0
    overlap_keys = set()
    incoming_keys = set()

    for record in existing_records:
        key = canonical_url(record.get("url"))
        if not key:
            merged.append(record)
            continue
        if key in positions:
            duplicate_existing += 1
            index = positions[key]
            if merge_provenance:
                merged[index] = _merge_provenance(merged[index], record)
            else:
                merged[index] = {**merged[index], **record}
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
            if merge_provenance:
                merged[index] = _merge_provenance(merged[index], record)
            else:
                merged[index] = {**merged[index], **record}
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
