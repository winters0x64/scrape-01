# wayback_cdx.py -- extract youtube video IDs from the wayback machine's CDX index
#
# The internet archive indexes every URL it crawls. Query their CDX API
# for archived youtube.com/watch?v= URLs with collapse=urlkey for dedup.
# 804M+ archived watch URLs. No auth, no API key.
#
# Strategy: query 2-char video ID prefixes (e.g. watch?v=dQ) with
# collapse=urlkey to get unique URLs per prefix. 64^2 = 4096 prefixes
# covers the full ID space.

import re
import asyncio
import aiohttp
from config import SSL_CONTEXT
from video_id import is_valid_video_id, VIDEO_ID_ALPHABET

CDX_API = "https://web.archive.org/cdx/search/cdx"

VIDEO_ID_FROM_URL = re.compile(r'[?&]v=([A-Za-z0-9_-]{11})')


def extract_ids_from_cdx_lines(text):
    """Pull video IDs out of CDX URL lines."""
    ids = set()
    for line in text.splitlines():
        for match in VIDEO_ID_FROM_URL.finditer(line):
            vid = match.group(1)
            if is_valid_video_id(vid):
                ids.add(vid)
    return ids


async def query_cdx_prefix(session, vid_prefix, limit=500):
    """Query CDX for youtube watch URLs starting with a video ID prefix."""
    params = {
        "url": f"www.youtube.com/watch?v={vid_prefix}",
        "matchType": "prefix",
        "output": "text",
        "fl": "original",
        "collapse": "urlkey",
        "limit": str(limit),
    }
    try:
        async with session.get(CDX_API, params=params,
                               timeout=aiohttp.ClientTimeout(total=45),
                               ssl=SSL_CONTEXT) as resp:
            if resp.status != 200:
                return set()
            text = await resp.text()
            return extract_ids_from_cdx_lines(text)
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return set()


async def harvest_wayback_ids(prefixes, limit_per_prefix=500, concurrency=3):
    """Fetch CDX results for multiple video ID prefixes."""
    all_ids = set()
    semaphore = asyncio.Semaphore(concurrency)

    async def _fetch(session, prefix):
        async with semaphore:
            ids = await query_cdx_prefix(session, prefix, limit=limit_per_prefix)
            return prefix, ids

    connector = aiohttp.TCPConnector(limit=concurrency * 2, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [_fetch(session, p) for p in prefixes]
        results = await asyncio.gather(*tasks)

        for prefix, ids in results:
            new = ids - all_ids
            all_ids.update(ids)
            if ids:
                print(f"    v={prefix}*: {len(ids)} IDs ({len(new)} new)")

    return all_ids


def generate_prefixes(length=2):
    """Generate video ID prefixes of given length using the base64 alphabet."""
    chars = VIDEO_ID_ALPHABET
    if length == 1:
        return list(chars)
    prefixes = []
    for a in chars:
        for b in chars:
            prefixes.append(a + b)
            if length >= 3:
                for c in chars:
                    prefixes.append(a + b + c)
    return prefixes


async def demo():
    print("=== Wayback Machine CDX Demo ===\n")

    # sample 10 2-char prefixes to show it works
    sample_prefixes = ["dQ", "jN", "kJ", "9b", "hT", "Lx", "mR", "Zp", "aB", "Yw"]
    print(f"  Querying {len(sample_prefixes)} prefixes (500 URLs each)...\n")

    ids = await harvest_wayback_ids(sample_prefixes, limit_per_prefix=500, concurrency=3)

    print(f"\n  Total unique video IDs: {len(ids)}")
    if ids:
        print(f"  Sample: {list(ids)[:10]}")

    print(f"\n=== Scale ===")
    avg = len(ids) / len(sample_prefixes) if sample_prefixes else 0
    total_prefixes = 64 * 64
    print(f"  {avg:.0f} IDs/prefix avg x {total_prefixes} 2-char prefixes = ~{avg * total_prefixes:,.0f} IDs")
    print(f"  804M archived watch URLs total (from CDX page count)")
    print(f"  After dedup: 500M-2B unique IDs")
    print(f"  No auth, free, complements Common Crawl")


if __name__ == "__main__":
    asyncio.run(demo())
