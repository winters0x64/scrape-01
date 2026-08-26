"""
Systematic Search Enumeration — query-driven video discovery.

YouTube's InnerTube search endpoint can be used to discover videos by
systematically generating search queries that cover the content space.
Each search returns ~20 video IDs per page, with pagination allowing
up to ~500 results per query.

Query generation strategies:
  1. Dictionary words — every English word as a search query
  2. Bigrams/trigrams — common word combinations
  3. Numeric queries — dates (2024-01-01), numbers, phone numbers
  4. Single characters — a, b, c, ..., 0, 1, 2, ...
  5. Language-specific — queries in top 20 languages by YouTube usage
  6. Category terms — music, gaming, cooking, tutorial, etc.

Why this works:
  - Most YouTube videos have titles, descriptions, or tags
  - A sufficiently diverse query set will match most "discoverable" videos
  - InnerTube search has no published quota (unlike Data API v3's 10K units/day)

Why this isn't enough alone:
  - Videos with minimal/no metadata won't match any text query
  - The long tail (1-view videos, unnamed phone uploads) is unreachable by search
  - Each query returns at most ~500 results even with pagination
  - Overlap between queries means diminishing returns

This method is best combined with UU playlist enumeration and graph crawling
to maximize coverage of the "discoverable" portion of YouTube.
"""

import asyncio
import string
import aiohttp
from innertube import search_videos
from config import SSL_CONTEXT


# Query generators — each produces a stream of search queries
# designed to cover different segments of YouTube's content space

def generate_single_char_queries() -> list[str]:
    """
    Single character queries (a-z, 0-9).

    These extremely broad queries return YouTube's "top" results for each character.
    Useful for bootstrapping — each character returns different popular videos.
    36 queries × ~100 IDs each = ~3,600 seed IDs with almost no overlap.
    """
    return list(string.ascii_lowercase + string.digits)


def generate_bigram_queries() -> list[str]:
    """
    All two-letter combinations (aa, ab, ..., zz).

    676 queries that hit a broader swath of YouTube's search index.
    Many of these match video titles, tags, or channel names.
    676 queries × ~100 IDs = ~60K IDs (with ~30% overlap ≈ ~40K unique).
    """
    return [a + b for a in string.ascii_lowercase for b in string.ascii_lowercase]


def generate_date_queries(start_year: int = 2005, end_year: int = 2026) -> list[str]:
    """
    Date-formatted queries to catch videos with dates in titles.

    A huge number of YouTube videos include dates in their titles
    (news broadcasts, vlogs, sports highlights, etc.). Querying by date
    catches content that text-based queries might miss.
    """
    queries = []
    for year in range(start_year, end_year + 1):
        for month in range(1, 13):
            queries.append(f"{year}-{month:02d}")
            queries.append(f"{month:02d}/{year}")
    return queries


def generate_category_queries() -> list[str]:
    """
    Category and topic queries covering YouTube's major content verticals.

    Each category has distinct vocabulary that video creators use in titles
    and descriptions. By querying across categories, we ensure coverage
    of YouTube's content diversity.
    """
    return [
        # Music
        "official music video", "lyrics", "live performance", "remix", "cover song",
        # Gaming
        "gameplay", "walkthrough", "let's play", "speedrun", "game review",
        # Education
        "tutorial", "how to", "explained", "lecture", "course",
        # Entertainment
        "funny", "prank", "challenge", "react", "compilation",
        # News & Politics
        "breaking news", "interview", "documentary", "analysis",
        # Science & Tech
        "unboxing", "review", "benchmark", "teardown", "experiment",
        # Sports
        "highlights", "full match", "goals", "training",
        # Lifestyle
        "vlog", "day in the life", "routine", "haul", "recipe",
        # Regional
        "bollywood", "kpop", "anime", "telenovela",
        # Languages (top YouTube markets)
        "video", "видео", "वीडियो", "ভিডিও", "فيديو", "動画",
    ]


async def systematic_search(
    queries: list[str],
    concurrency: int = 5,
    max_pages_per_query: int = 2,
) -> tuple[set[str], dict]:
    """
    Run a batch of search queries and collect all discovered video IDs.

    Concurrency is conservative because InnerTube search is heavier than
    thumbnail probing — each request triggers YouTube's search backend.
    Too much concurrency risks temporary blocks.

    Returns:
      - Set of all unique video IDs discovered
      - Stats dict with per-query yield information
    """
    all_ids = set()
    stats = {"total_queries": len(queries), "per_query_yield": []}
    semaphore = asyncio.Semaphore(concurrency)

    async def _search(session, query):
        async with semaphore:
            ids = await search_videos(session, query, max_pages=max_pages_per_query)
            new_count = len(set(ids) - all_ids)
            all_ids.update(ids)
            stats["per_query_yield"].append({"query": query, "found": len(ids), "new": new_count})
            return ids

    connector = aiohttp.TCPConnector(limit=concurrency * 2, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [_search(session, q) for q in queries]
        await asyncio.gather(*tasks)

    return all_ids, stats


async def demo():
    """Demonstrate systematic search enumeration."""
    print("=== Systematic Search Enumeration Demo ===\n")

    # Use a small set of diverse queries for the demo
    queries = generate_single_char_queries()[:10] + generate_category_queries()[:10]
    print(f"Running {len(queries)} search queries...\n")

    discovered, stats = await systematic_search(queries, concurrency=3, max_pages_per_query=1)

    print(f"\n  Total unique video IDs: {len(discovered)}")
    print(f"  Queries executed: {stats['total_queries']}")

    yields = [y["found"] for y in stats["per_query_yield"]]
    avg_yield = sum(yields) / len(yields) if yields else 0
    print(f"  Avg IDs per query: {avg_yield:.1f}")
    print(f"  Sample IDs: {list(discovered)[:10]}")

    # Scale projection
    all_queries = (
        generate_single_char_queries()
        + generate_bigram_queries()
        + generate_date_queries()
        + generate_category_queries()
    )
    print(f"\n=== Scale Projection ===")
    print(f"  Total possible queries: {len(all_queries)}")
    print(f"  Estimated unique IDs at {avg_yield:.0f} avg/query: {int(len(all_queries) * avg_yield * 0.5):,}")
    print(f"  (0.5 factor for dedup/overlap between queries)")


if __name__ == "__main__":
    asyncio.run(demo())
