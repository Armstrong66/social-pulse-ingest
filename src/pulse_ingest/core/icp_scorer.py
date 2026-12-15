import re
from datetime import datetime, timezone

import pandas as pd

from pulse_ingest.core.hygiene import DOMAIN_PATTERN

# Order matters: VP/SVP must precede C-Suite/Founder so "Vice President" is not
# matched by "president".
TITLE_PATTERNS = (
    (
        "VP/SVP",
        re.compile(r"\b(svp|evp|vp|vice president)\b", re.IGNORECASE),
    ),
    (
        "C-Suite/Founder",
        re.compile(
            r"\b(ceo|cmo|cro|cto|coo|cfo|chief|founder|co-founder|"
            r"cofounder|(?<!product\s)owner|(?<!vice\s)president|managing partner)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "Director/Head",
        re.compile(
            r"\b(head of|director|principal|partner(?!\s+marketing)|lead(?!\s+gen))\b",
            re.IGNORECASE,
        ),
    ),
)


def classify_author(
    headline: str, author_type: str, author_profile_url: str
) -> tuple[str, str]:
    """Classify author seniority and ICP tier from headline, type, and profile URL."""
    lowered = (headline or "").lower()
    if author_type.lower() == "company" or "/company/" in (author_profile_url or "").lower():
        seniority = "Company"
    else:
        seniority = next(
            (label for label, pattern in TITLE_PATTERNS if pattern.search(lowered)),
            "Practitioner" if headline else "Unknown",
        )

    has_domain = bool(DOMAIN_PATTERN.search(lowered))
    if seniority in {"C-Suite/Founder", "VP/SVP", "Director/Head"} and has_domain:
        tier = "Tier_1_Leader"
    elif has_domain:
        tier = "Tier_2_Practitioner"
    else:
        tier = "Tier_3_Other"
    return seniority, tier


def compute_scores(
    reactions: int,
    comments: int,
    reposts: int,
    published_at: str,
    now: datetime,
) -> tuple[int, float]:
    """Compute weighted engagement_score and age-normalized velocity_score."""
    engagement = int(reactions) + 3 * int(comments) + 5 * int(reposts)
    if published_at:
        try:
            posted = datetime.fromisoformat(published_at.replace("Z", "+00:00"))
            if posted.tzinfo is None:
                posted = posted.replace(tzinfo=timezone.utc)
            days_old = max((now - posted).total_seconds() / 86400.0, 1.0)
        except ValueError:
            days_old = 2.0
    else:
        days_old = 2.0
    velocity = round(engagement / days_old, 2)
    return engagement, velocity


def assign_engagement_tiers(dataframe: pd.DataFrame) -> None:
    """Assign engagement_tier percentiles while protecting 0-engagement rows from Top_10_Pct."""
    if dataframe.empty:
        return
    scores = dataframe["engagement_score"]
    p90, p75, p40 = (scores.quantile(q) for q in (0.9, 0.75, 0.4))
    dataframe["engagement_tier"] = "Low"
    positive = scores > 0
    dataframe.loc[positive & (scores >= p40), "engagement_tier"] = "Mid"
    dataframe.loc[positive & (scores >= p75), "engagement_tier"] = "Top_25_Pct"
    dataframe.loc[positive & (scores >= p90), "engagement_tier"] = "Top_10_Pct"
