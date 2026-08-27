# search_enum.py -- systematic search queries to scrape video IDs
#
# Generate a ton of queries (single chars, bigrams, dates, category words),
# fire them at innertube search, and collect all the video IDs that come back.
# Each query gives ~20-100 IDs. Overlap between queries is ~30-50%.

import asyncio
import string
import aiohttp
from innertube import search_videos
from config import SSL_CONTEXT


def generate_single_char_queries():
    return list(string.ascii_lowercase + string.digits)


def generate_bigram_queries():
    return [a + b for a in string.ascii_lowercase for b in string.ascii_lowercase]


def generate_date_queries(start_year=2005, end_year=2026):
    queries = []
    for year in range(start_year, end_year + 1):
        for month in range(1, 13):
            queries.append(f"{year}-{month:02d}")
            queries.append(f"{month:02d}/{year}")
    return queries


def generate_category_queries():
    return [
        "official music video", "lyrics", "live performance", "remix", "cover song",
        "gameplay", "walkthrough", "let's play", "speedrun", "game review",
        "tutorial", "how to", "explained", "lecture", "course",
        "funny", "prank", "challenge", "react", "compilation",
        "breaking news", "interview", "documentary", "analysis",
        "unboxing", "review", "benchmark", "teardown", "experiment",
        "highlights", "full match", "goals", "training",
        "vlog", "day in the life", "routine", "haul", "recipe",
        "bollywood", "kpop", "anime", "telenovela",
        "video", "видео", "वीडियो", "ভিডিও", "فيديو", "動画",
    ]


async def systematic_search(queries, concurrency=5, max_pages_per_query=2):
    """Run a batch of search queries and collect all video IDs found."""
    all_ids = set()
    stats = {"total_queries": len(queries), "per_query_yield": []}
    semaphore = asyncio.Semaphore(concurrency)

    async def _search(session, query):
        async with semaphore:
            ids = await search_videos(session, query, max_pages=max_pages_per_query)
            new_count = len(set(ids) - all_ids)
            all_ids.update(ids)
            stats["per_query_yield"].append({"query": query, "found": len(ids), "new": new_count})

    connector = aiohttp.TCPConnector(limit=concurrency * 2, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        await asyncio.gather(*[_search(session, q) for q in queries])

    return all_ids, stats


async def demo():
    print("=== Systematic Search Enumeration Demo ===\n")

    queries = generate_single_char_queries()[:10] + generate_category_queries()[:10]
    print(f"Running {len(queries)} search queries...\n")

    discovered, stats = await systematic_search(queries, concurrency=3, max_pages_per_query=1)

    print(f"\n  Unique IDs: {len(discovered)}")
    print(f"  Queries run: {stats['total_queries']}")

    yields = [y["found"] for y in stats["per_query_yield"]]
    avg = sum(yields) / len(yields) if yields else 0
    print(f"  Avg per query: {avg:.1f}")
    print(f"  Sample: {list(discovered)[:10]}")

    all_queries = (generate_single_char_queries() + generate_bigram_queries()
                   + generate_date_queries() + generate_category_queries())
    print(f"\n=== Scale Projection ===")
    print(f"  Total possible queries: {len(all_queries)}")
    print(f"  Estimated unique IDs at {avg:.0f}/query: {int(len(all_queries) * avg * 0.5):,}")
    print(f"  (0.5x dedup factor)")


if __name__ == "__main__":
    asyncio.run(demo())
