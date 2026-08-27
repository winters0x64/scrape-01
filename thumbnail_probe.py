# thumbnail_probe.py -- check if a video exists by hitting the CDN
#
# HEAD i.ytimg.com/vi/{id}/hqdefault.jpg
#   -> 200 + big Content-Length = real video
#   -> 404 + 1097 bytes = doesn't exist
#
# CDN endpoints barely rate-limit compared to app servers, so this
# scales linearly with machines/proxies. ~300 req/s from one box.

import asyncio
import time
import aiohttp
from config import THUMBNAIL_URL_TEMPLATE, THUMBNAIL_VALID_THRESHOLD, DEFAULT_CONCURRENCY, DEFAULT_TIMEOUT, SSL_CONTEXT


async def check_video_exists(session, video_id):
    """HEAD request to thumbnail CDN. Returns (video_id, exists, content_length)."""
    url = THUMBNAIL_URL_TEMPLATE.format(video_id=video_id)
    try:
        async with session.head(url, timeout=aiohttp.ClientTimeout(total=DEFAULT_TIMEOUT)) as resp:
            content_length = int(resp.headers.get("Content-Length", 0))
            return (video_id, resp.status == 200, content_length)
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return (video_id, False, 0)


async def probe_batch(video_ids, concurrency=DEFAULT_CONCURRENCY):
    """Check a bunch of IDs concurrently."""
    semaphore = asyncio.Semaphore(concurrency)
    results = []

    async def _probe(session, video_id):
        async with semaphore:
            results.append(await check_video_exists(session, video_id))

    connector = aiohttp.TCPConnector(limit=concurrency, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        await asyncio.gather(*[_probe(session, vid) for vid in video_ids])

    return results


async def benchmark_throughput(video_ids, concurrency=DEFAULT_CONCURRENCY):
    """Measure req/s from a single machine."""
    start = time.monotonic()
    results = await probe_batch(video_ids, concurrency)
    elapsed = time.monotonic() - start

    valid_count = sum(1 for _, exists, _ in results if exists)
    total = len(results)

    return {
        "total_checked": total,
        "valid_found": valid_count,
        "invalid": total - valid_count,
        "elapsed_seconds": round(elapsed, 2),
        "requests_per_second": round(total / elapsed, 1) if elapsed > 0 else 0,
        "hit_rate": round(valid_count / total * 100, 4) if total > 0 else 0,
    }


async def demo():
    from video_id import generate_random_video_id

    known_valid = ["dQw4w9WgXcQ", "jNQXAC9IVRw", "kJQP7kiw5Fk", "9bZkp7q19f0", "JGwWNGJdvx8"]
    random_ids = [generate_random_video_id() for _ in range(20)]

    all_ids = known_valid + random_ids
    print("=== Thumbnail CDN Probe Demo ===\n")
    print(f"Testing {len(known_valid)} known valid + {len(random_ids)} random IDs\n")

    results = await probe_batch(all_ids, concurrency=10)

    print(f"{'Video ID':<15} {'Exists':<8} {'Content-Length':<15} {'Note'}")
    print("-" * 55)
    for vid, exists, cl in results:
        if vid in known_valid:
            note = "known valid" if exists else "UNEXPECTED"
        else:
            note = "UNEXPECTED HIT" if exists else "expected invalid"
        print(f"{vid:<15} {str(exists):<8} {cl:<15} {note}")

    print(f"\n=== Throughput Benchmark ===\n")
    bench_ids = known_valid * 20 + [generate_random_video_id() for _ in range(100)]
    stats = await benchmark_throughput(bench_ids, concurrency=30)
    for k, v in stats.items():
        print(f"  {k}: {v}")

    rps = stats["requests_per_second"]
    print(f"\n  1 machine:  {rps:.0f} req/s")
    print(f"  32k CPUs:   {rps * 32000:.0f} req/s (~{rps * 32000 / 1e6:.1f}M/s)")
    print(f"  10B checks: {10e9 / (rps * 32000) / 3600:.1f} hours")


if __name__ == "__main__":
    asyncio.run(demo())
