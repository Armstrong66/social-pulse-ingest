import re

from pulse_ingest.core.urls import normalize_nfkc

HASHTAG_PATTERN = re.compile(r"#([A-Za-z0-9_]+)")
JOB_SPAM_PATTERN = re.compile(
    r"\b(we are hiring|we're hiring|apply now|job opening|"
    r"hiring for a|dm me your resume)\b",
    re.IGNORECASE,
)
RELEVANT_CONTENT_PATTERN = re.compile(
    r"\b(strategy|ai|gtm|go-to-market|go to market)\b", re.IGNORECASE
)
DOMAIN_PATTERN = re.compile(
    r"\b(gtm|go-to-market|go to market|b2b|marketing|growth|revops|"
    r"revenue|demand gen|product marketing|sales|ai|agentic|llm|"
    r"automation|saas)\b",
    re.IGNORECASE,
)

# Lightweight ASCII/English check when optional langdetect is not installed
NON_ENGLISH_STOPWORDS = re.compile(
    r"\b(el|la|los|las|para|con|una|que|del|les|des|pour|avec|dans|est|une|der|die|das|und|mit|für|não|com|uma|como)\b",
    re.IGNORECASE,
)
ENGLISH_STOPWORDS = re.compile(
    r"\b(the|and|for|with|that|this|from|your|are|you|how|what|why|into)\b",
    re.IGNORECASE,
)


def extract_hashtags(full_text: str, repost_thoughts: str = "") -> str:
    tags = list(
        dict.fromkeys(
            m.lower() for m in HASHTAG_PATTERN.findall(f"{full_text}\n{repost_thoughts}")
        )
    )
    return "|".join(tags)


def is_likely_non_english(text: str) -> bool:
    """Fast deterministic check for clearly non-English posts."""
    if not text or len(text) < 60:
        return False
    en_hits = len(ENGLISH_STOPWORDS.findall(text))
    non_en_hits = len(NON_ENGLISH_STOPWORDS.findall(text))
    if non_en_hits >= 4 and en_hits <= 1:
        return True
    ascii_letters = sum(1 for ch in text if "a" <= ch.lower() <= "z")
    alpha_chars = sum(1 for ch in text if ch.isalpha())
    return alpha_chars > 20 and (ascii_letters / alpha_chars) < 0.55


STUB_TITLE_PATTERN = re.compile(r"^.{1,60}[’']s\s+post$", re.IGNORECASE)


def evaluate_junk_reason(
    full_text: str,
    repost_thoughts: str,
    post_type: str,
    *,
    min_chars: int = 60,
    filter_non_english: bool = False,
    filter_domain: bool = False,
    reactions: int = 0,
    comments: int = 0,
    reposts: int = 0,
) -> str | None:
    """Return objective hygiene junk_reason, or None if the post passes Silver hygiene."""
    cleaned_full = normalize_nfkc(full_text)
    cleaned_thoughts = normalize_nfkc(repost_thoughts)
    combined = f"{cleaned_full}\n{cleaned_thoughts}".strip()

    if not cleaned_full:
        return "empty_text"
    has_good_engagement = reactions >= 10 or comments >= 3 or reposts >= 2
    is_stub_title = bool(STUB_TITLE_PATTERN.match(cleaned_full)) and not cleaned_thoughts
    passes_length = (
        len(cleaned_full) >= min_chars
        or (post_type == "repost_with_thoughts" and len(combined) >= min_chars)
        or (has_good_engagement and not is_stub_title)
    )
    if not passes_length:
        return "short_text"
    if JOB_SPAM_PATTERN.search(combined) and not RELEVANT_CONTENT_PATTERN.search(combined):
        return "job_spam"
    if filter_non_english and is_likely_non_english(combined):
        return "non_english"
    if filter_domain and not DOMAIN_PATTERN.search(combined):
        return "off_topic"
    return None
