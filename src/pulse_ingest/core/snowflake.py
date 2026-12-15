from datetime import datetime, timedelta, timezone

MIN_LINKEDIN_TIMESTAMP = datetime(2015, 1, 1, tzinfo=timezone.utc)


def decode_snowflake_utc(
    post_id: str | int, now: datetime | None = None
) -> datetime | None:
    """Decode a 64-bit LinkedIn Snowflake activity/ugcPost ID to UTC via `int(post_id) >> 22`."""
    try:
        numeric_id = int(str(post_id).strip())
    except (TypeError, ValueError):
        return None

    if numeric_id <= 0:
        return None

    timestamp_ms = numeric_id >> 22
    try:
        decoded = datetime.fromtimestamp(timestamp_ms / 1000.0, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None

    upper_bound = (now or datetime.now(timezone.utc)) + timedelta(days=1)
    if decoded < MIN_LINKEDIN_TIMESTAMP or decoded > upper_bound:
        return None
    return decoded


def resolve_published_at(
    post_id: str | int,
    api_published_at: str = "",
    now: datetime | None = None,
) -> tuple[str, str | None]:
    """Return (iso_utc, anomaly_detail_if_drift) preferring Snowflake UTC over API date."""
    snowflake_dt = decode_snowflake_utc(post_id, now=now)
    api_dt: datetime | None = None
    if api_published_at:
        try:
            parsed = datetime.fromisoformat(api_published_at.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            api_dt = parsed.astimezone(timezone.utc)
        except ValueError:
            api_dt = None

    if snowflake_dt and api_dt:
        drift_seconds = abs((snowflake_dt - api_dt).total_seconds())
        if drift_seconds > 86400:
            return (
                snowflake_dt.isoformat(),
                f"Snowflake ({snowflake_dt.isoformat()}) vs API ({api_dt.isoformat()}) "
                f"drift={round(drift_seconds / 3600, 2)}h",
            )
        return snowflake_dt.isoformat(), None

    if snowflake_dt:
        return snowflake_dt.isoformat(), None
    if api_dt:
        return api_dt.isoformat(), None
    return "", None
