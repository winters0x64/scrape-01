"""
Recommendation Graph Crawl — BFS through YouTube's video network.

YouTube's recommendation engine connects videos through "related videos" and
"up next" suggestions. This forms a massive directed graph where edges represent
recommendations. By crawling this graph from seed videos, we can discover
billions of interconnected videos.

The approach:
  1. Start with a set of seed video IDs (from search, channels, or known IDs)
  2. For each video, fetch its related/recommended videos via InnerTube /next
  3. Add newly discovered IDs to the queue, skip already-seen ones
  4. Repeat until we've exhausted the reachable graph or hit our target

Why BFS over DFS:
  - BFS explores breadth-first, covering more of the graph's "surface area"
  - DFS would drill deep into niche rabbit holes
  - For enumeration, breadth gives better coverage per request

Strengths:
  - Discovers videos that are well-connected (popular, trending, recommended)
  - Each seed video yields 10-20 new IDs → exponential expansion
  - No API key or authentication needed (InnerTube)

Weaknesses:
  - Biased toward popular content (recommendation algorithm favors engagement)
  - Cannot reach isolated videos (1 view, no recommendations pointing to them)
  - Diminishing returns after a few billion — the "popular web" is finite
  - That's why we need thumbnail probing for the long tail
"""

import asyncio
import time
from collections import deque
import aiohttp
from innertube import get_related_videos
from config import DEFAULT_CONCURRENCY, SSL_CONTEXT


async def bfs_crawl(
    seed_ids: list[str],
    max_videos: int = 1000,
    concurrency: int = 10,
) -> set[str]:
    """
    BFS crawl through YouTube's recommendation graph.

    Starting from seed videos, expand outward through related video suggestions.
    Uses a seen-set for deduplication and a queue for BFS ordering.

    At scale, the seen-set would be a distributed bloom filter (15B entries ≈ 18GB).
    For this POC we use a Python set which works fine for thousands of IDs.

    Concurrency is kept lower than thumbnail probing because each InnerTube /next
    request is heavier (full JSON response with video metadata) and YouTube's
    app servers are more rate-limit-sensitive than the thumbnail CDN.
    """
    seen = set(seed_ids)
    queue = deque(seed_ids)
    semaphore = asyncio.Semaphore(concurrency)
    discovered_count = len(seed_ids)

    start = time.monotonic()

    connector = aiohttp.TCPConnector(limit=concurrency * 2, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:

        async def _expand(video_id: str) -> list[str]:
            async with semaphore:
                return await get_related_videos(session, video_id)

        while queue and discovered_count < max_videos:
            # Process a batch from the queue
            batch_size = min(concurrency, len(queue), max_videos - discovered_count)
            batch = [queue.popleft() for _ in range(batch_size) if queue]

            tasks = [_expand(vid) for vid in batch]
            results = await asyncio.gather(*tasks)

            new_ids = []
            for related_ids in results:
                for vid in related_ids:
                    if vid not in seen:
                        seen.add(vid)
                        queue.append(vid)
                        new_ids.append(vid)
                        discovered_count += 1

            elapsed = time.monotonic() - start
            print(
                f"  [BFS] {elapsed:.1f}s | "
                f"Discovered: {discovered_count} | "
                f"Queue: {len(queue)} | "
                f"Batch expanded: {len(batch)} → {len(new_ids)} new"
            )

            if not new_ids:
                break

    return seen


async def demo():
    """Demonstrate BFS graph crawl from a single seed video."""
    print("=== Recommendation Graph Crawl Demo ===\n")

    # Seed with a few well-known videos
    seeds = [
        "dQw4w9WgXcQ",  # Rick Astley
        "jNQXAC9IVRw",  # First YouTube video
    ]

    print(f"Seeds: {seeds}")
    print(f"Target: 200 videos\n")

    discovered = await bfs_crawl(seeds, max_videos=200, concurrency=5)

    print(f"\n  Total unique video IDs discovered: {len(discovered)}")
    print(f"  Expansion ratio: {len(seeds)} seeds → {len(discovered)} videos")
    print(f"  Sample discovered IDs: {list(discovered)[:10]}")

    # Show the math at scale
    print(f"\n=== Scale Projection ===")
    print(f"  If each video yields ~15 new IDs on average:")
    print(f"  After 1 hop:  {len(seeds) * 15}")
    print(f"  After 2 hops: {len(seeds) * 15 * 15}")
    print(f"  After 3 hops: {len(seeds) * 15 * 15 * 15}")
    print(f"  After 6 hops: {len(seeds) * 15**6:,} (with overlap/dedup)")
    print(f"  Real-world: ~2-5B unique IDs before saturation (diminishing returns)")


if __name__ == "__main__":
    asyncio.run(demo())
