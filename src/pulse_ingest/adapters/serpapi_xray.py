import os
import re
from collections.abc import Callable

import httpx
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from pulse_ingest.core.urls import canonical_url, extract_entity_id

DEFAULT_XRAY_QUERIES = (
    'site:linkedin.com/in ("VP Marketing" OR "CMO" OR "Head of GTM" OR "CRO") ("AI" OR "Agentic" OR "B2B SaaS")',
    'site:linkedin.com/in ("Founder" OR "CEO" OR "CTO") ("AI agents" OR "agentic AI" OR "LLM")',
    'site:linkedin.com/in ("VP Growth" OR "Head of Growth" OR "RevOps" OR "Product Marketing") ("AI" OR "GTM")',
    'site:linkedin.com/in ("AI Engineer" OR "Head of AI" OR "Chief AI Officer") ("agents" OR "automation" OR "enterprise")',
    'site:linkedin.com/company ("AI agents" OR "agentic AI" OR "B2B SaaS" OR "go-to-market")',
    'site:linkedin.com/company ("marketing automation" OR "revenue intelligence" OR "generative AI")',
)


class SerpApiXrayAdapter:
    """Discovers verified LinkedIn profile & company seeds via SerpAPI X-Ray (`1 call = ~10 entities`)."""

    provider_name = "serpapi_xray"
    branch = "sustainable"
    endpoint = "https://serpapi.com/search.json"

    def __init__(self, api_key: str | None = None) -> None:
        self.api_key = api_key if api_key is not None else os.getenv("SERPAPI_KEY", "")

    def is_configured(self) -> bool:
        return bool(self.api_key) and self.api_key != "YOUR_SERPAPI_KEY"

    @retry(
        retry=retry_if_exception_type(httpx.HTTPError),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=8),
        reraise=True,
    )
    def _fetch_page(self, client: httpx.Client, query: str, page: int) -> dict:
        resp = client.get(
            self.endpoint,
            params={
                "api_key": self.api_key,
                "engine": "google",
                "q": query,
                "num": 10,
                "start": (page - 1) * 10,
            },
        )
        resp.raise_for_status()
        return resp.json()

    def discover_seeds(
        self,
        queries: tuple[str, ...] = DEFAULT_XRAY_QUERIES,
        pages: int = 2,
        max_calls: int = 0,
        start_page_fn: Callable[[str], int] | None = None,
        on_page: Callable[[list[dict], int, str, int], None] | None = None,
    ) -> tuple[list[dict], int]:
        seeds: list[dict] = []
        seen_ids: set[str] = set()
        calls_used = 0

        with httpx.Client(timeout=45.0) as client:
            for query in queries:
                start_p = start_page_fn(query) if start_page_fn else 1
                for page in range(start_p, start_p + pages):
                    if max_calls > 0 and calls_used >= max_calls:
                        return seeds, calls_used
                    calls_used += 1
                    data = self._fetch_page(client, query, page)
                    results = data.get("organic_results", [])
                    if not results:
                        if on_page:
                            on_page([], calls_used, query, page)
                        break

                    page_seeds: list[dict] = []
                    for item in results:
                        url = canonical_url(item.get("link", ""))
                        if not ("linkedin.com/in/" in url or "linkedin.com/company/" in url):
                            continue
                        entity_id = extract_entity_id(url)
                        if entity_id in seen_ids:
                            continue
                        seen_ids.add(entity_id)

                        title = str(item.get("title") or "")
                        display_name = re.split(r"\s*[-|]\s*", title)[0].strip()
                        headline = str(item.get("snippet") or "")[:200]
                        entity_type = "company" if "/company/" in url else "person"

                        seed = {
                            "entity_id": entity_id,
                            "entity_type": entity_type,
                            "profile_url": url,
                            "display_name": display_name,
                            "headline": headline,
                            "icp_tier": "Tier_1_Leader" if entity_type == "person" else "Tier_2_Practitioner",
                            "source": self.provider_name,
                            "source_vendor": self.provider_name,
                            "provider_branch": self.branch,
                        }
                        page_seeds.append(seed)
                        seeds.append(seed)

                    if on_page:
                        on_page(page_seeds, calls_used, query, page)
        return seeds, calls_used


class SerperXrayAdapter(SerpApiXrayAdapter):
    """One-time burst Google X-Ray seed discovery via Serper.dev (2,500 free queries)."""

    provider_name = "serper_xray"
    branch = "burst"
    endpoint = "https://google.serper.dev/search"

    def __init__(self, api_key: str | None = None) -> None:
        self.api_key = api_key if api_key is not None else os.getenv("SERPER_API_KEY", "")

    def is_configured(self) -> bool:
        return bool(self.api_key) and self.api_key != "YOUR_SERPER_API_KEY"

    @retry(
        retry=retry_if_exception_type(httpx.HTTPError),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=8),
        reraise=True,
    )
    def _fetch_page(self, client: httpx.Client, query: str, page: int) -> dict:
        resp = client.post(
            self.endpoint,
            headers={
                "X-API-KEY": self.api_key,
                "Content-Type": "application/json",
            },
            json={"q": query, "num": 10, "page": page},
        )
        resp.raise_for_status()
        data = resp.json()
        return {"organic_results": data.get("organic", [])}
