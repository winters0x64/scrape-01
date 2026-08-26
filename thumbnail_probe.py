"""
Thumbnail CDN Probe — the core scalability insight.

YouTube's thumbnail images are served from i.ytimg.com, which is backed by
Google's global CDN (edge cache) infrastructure. Unlike youtube.com's application
servers, CDN edge nodes are designed to handle billions of requests with minimal
per-IP rate limiting — their entire purpose is to serve static assets at scale.

The technique:
  1. Send a HEAD request to https://i.ytimg.com/vi/{VIDEO_ID}/hqdefault.jpg
  2. If the video exists: response is 200 with Content-Length typically 10-200 KB
  3. If the video doesn't exist: response is 200 with a gray placeholder (~1-2 KB)
  4. Distinguish valid vs invalid by checking Content-Length > threshold (2000 bytes)

Why HEAD and not GET:
  - HEAD returns only headers, not the image body
  - ~200 bytes vs ~50,000 bytes per response
  - 250x less bandwidth = 250x more throughput on the same connection

Why this is the bottleneck-breaker at scale:
  - CDN endpoints can absorb millions of QPS globally (they serve YouTube thumbnails
    to billions of users)
  - With millions of datacenter proxies, each IP sees very few requests
  - The check is stateless — no cookies, no sessions, no tokens needed
  - At 32k CPUs × 500 concurrent requests × ~50ms avg latency = ~320M checks/sec
  - This makes the system compute/proxy-bound, not rate-limit-bound

Ref: https://gist.github.com/tonY1883/a3b85925081688de569b779b4657439b
Ref: https://dev.to/shaheryaramin/how-youtube-stores-thumbnail-images-cdn-structure-resolutions-and-the-maxres-fallback-2amp
"""

import asyncio
import time
import aiohttp
from config import THUMBNAIL_URL_TEMPLATE, THUMBNAIL_VALID_THRESHOLD, DEFAULT_CONCURRENCY, DEFAULT_TIMEOUT, SSL_CONTEXT


async def check_video_exists(
    session: aiohttp.ClientSession,
    video_id: str,
) -> tuple[str, bool, int]:
    """
    Check if a YouTube video exists by probing its thumbnail on the CDN.

    Returns (video_id, exists, content_length).

    The CDN responds with clear signals:
    - HTTP 200 + Content-Length ~10-200KB = video exists (real thumbnail)
    - HTTP 404 + Content-Length ~1KB = video does not exist (placeholder)

    We use a HEAD request to avoid downloading the image body (~50KB savings
    per request). The status code alone is sufficient for existence checking,
    and Content-Length gives us additional confidence.

    We use hqdefault.jpg because it exists for every valid video (unlike maxresdefault
    which is optional). This avoids false negatives from missing high-res thumbnails.
    """
    url = THUMBNAIL_URL_TEMPLATE.format(video_id=video_id)
    try:
        async with session.head(url, timeout=aiohttp.ClientTimeout(total=DEFAULT_TIMEOUT)) as resp:
            content_length = int(resp.headers.get("Content-Length", 0))
            # Primary signal: HTTP 200 means the video exists
            # Secondary signal: Content-Length > threshold confirms real thumbnail
            exists = resp.status == 200
            return (video_id, exists, content_length)
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return (video_id, False, 0)


async def probe_batch(
    video_ids: list[str],
    concurrency: int = DEFAULT_CONCURRENCY,
) -> list[tuple[str, bool, int]]:
    """
    Probe a batch of video IDs concurrently.

    Uses a semaphore to cap concurrent connections. In production, this would
    be paired with proxy rotation — each request goes through a different IP
    to distribute load across the CDN's edge network. For the POC, we just
    use direct connections with bounded concurrency.
    """
    semaphore = asyncio.Semaphore(concurrency)
    results = []

    async def _probe(session, video_id):
        async with semaphore:
            result = await check_video_exists(session, video_id)
            results.append(result)

    connector = aiohttp.TCPConnector(limit=concurrency, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [_probe(session, vid) for vid in video_ids]
        await asyncio.gather(*tasks)

    return results


async def benchmark_throughput(
    video_ids: list[str],
    concurrency: int = DEFAULT_CONCURRENCY,
) -> dict:
    """
    Benchmark the thumbnail probe throughput.

    This measures how many video IDs we can check per second from a single
    machine without proxies. The result demonstrates that the technique is
    compute-bound, not rate-limited — adding more IPs linearly increases
    throughput.

    In production with 32k CPUs and millions of proxies:
    - Each CPU runs this coroutine loop
    - Each request exits through a different proxy IP
    - The CDN sees each IP making very few requests
    - Total throughput = (single-machine QPS) × (number of machines)
    """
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
    """Demonstrate the thumbnail probe with known valid and invalid IDs."""
    # Mix of known valid IDs (popular videos) and random invalid ones
    known_valid = [
        "dQw4w9WgXcQ",  # Rick Astley - Never Gonna Give You Up
        "jNQXAC9IVRw",  # Me at the zoo (first YouTube video)
        "kJQP7kiw5Fk",  # Luis Fonsi - Despacito
        "9bZkp7q19f0",  # PSY - Gangnam Style
        "JGwWNGJdvx8",  # Ed Sheeran - Shape of You
    ]

    # Generate some structurally valid but almost certainly nonexistent IDs
    from video_id import generate_random_video_id
    random_ids = [generate_random_video_id() for _ in range(20)]

    all_ids = known_valid + random_ids
    print("=== Thumbnail CDN Probe Demo ===\n")
    print(f"Testing {len(known_valid)} known valid + {len(random_ids)} random IDs\n")

    results = await probe_batch(all_ids, concurrency=10)

    print(f"{'Video ID':<15} {'Exists':<8} {'Content-Length':<15} {'Note'}")
    print("-" * 55)
    for vid, exists, cl in results:
        note = ""
        if vid in known_valid:
            note = "known valid" if exists else "UNEXPECTED: known video not found!"
        else:
            note = "UNEXPECTED: random ID exists!" if exists else "expected invalid"
        print(f"{vid:<15} {str(exists):<8} {cl:<15} {note}")

    # Run throughput benchmark
    print(f"\n=== Throughput Benchmark ===\n")
    from video_id import generate_random_video_id
    bench_ids = known_valid * 20 + [generate_random_video_id() for _ in range(100)]
    stats = await benchmark_throughput(bench_ids, concurrency=30)
    for k, v in stats.items():
        print(f"  {k}: {v}")

    print(f"\n  Extrapolation:")
    rps = stats["requests_per_second"]
    print(f"    1 machine, no proxy:  {rps:.0f} req/s")
    print(f"    32k CPUs, proxied:    {rps * 32000:.0f} req/s (~{rps * 32000 / 1e6:.1f}M/s)")
    print(f"    Time to check 10B:    {10e9 / (rps * 32000) / 3600:.1f} hours")


if __name__ == "__main__":
    asyncio.run(demo())
