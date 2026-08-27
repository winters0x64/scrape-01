# graph_crawl.py -- BFS through youtube's recommendation graph
#
# Start from seed videos, follow /next recommendations, collect new IDs.
# Each video gives ~15 related videos, so it fans out fast.
# Biased toward popular stuff though -- long tail needs other methods.

import asyncio
import time
from collections import deque
import aiohttp
from innertube import get_related_videos
from config import DEFAULT_CONCURRENCY, SSL_CONTEXT


async def bfs_crawl(seed_ids, max_videos=1000, concurrency=10):
    """BFS through recommendations starting from seed videos."""
    seen = set(seed_ids)
    queue = deque(seed_ids)
    semaphore = asyncio.Semaphore(concurrency)
    start = time.monotonic()

    connector = aiohttp.TCPConnector(limit=concurrency * 2, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:

        async def _expand(video_id):
            async with semaphore:
                return await get_related_videos(session, video_id)

        while queue and len(seen) < max_videos:
            batch_size = min(concurrency, len(queue), max_videos - len(seen))
            batch = [queue.popleft() for _ in range(batch_size) if queue]

            results = await asyncio.gather(*[_expand(vid) for vid in batch])

            new_ids = []
            for related_ids in results:
                for vid in related_ids:
                    if vid not in seen:
                        seen.add(vid)
                        queue.append(vid)
                        new_ids.append(vid)

            elapsed = time.monotonic() - start
            print(f"  [BFS] {elapsed:.1f}s | Discovered: {len(seen)} | "
                  f"Queue: {len(queue)} | Batch expanded: {len(batch)} -> {len(new_ids)} new")

            if not new_ids:
                break

    return seen


async def demo():
    print("=== Recommendation Graph Crawl Demo ===\n")

    seeds = ["dQw4w9WgXcQ", "jNQXAC9IVRw"]
    print(f"Seeds: {seeds}")
    print(f"Target: 200 videos\n")

    discovered = await bfs_crawl(seeds, max_videos=200, concurrency=5)

    print(f"\n  Total discovered: {len(discovered)}")
    print(f"  Expansion: {len(seeds)} seeds -> {len(discovered)} videos")
    print(f"  Sample: {list(discovered)[:10]}")

    print(f"\n=== Scale Projection ===")
    print(f"  ~15 new IDs per video on avg")
    print(f"  After 6 hops: {len(seeds) * 15**6:,} (with heavy dedup)")
    print(f"  Realistically: ~2-5B unique before diminishing returns")


if __name__ == "__main__":
    asyncio.run(demo())
