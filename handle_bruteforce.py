"""
Handle Brute-Force — discover channels via short YouTube handles.

YouTube handles (/@username) are 3-30 characters: letters, digits, underscores,
hyphens, periods. Must start with a letter. Not case-sensitive.

Why this works for long-tail:
  - Short handles (3-4 chars) are a small, exhaustible keyspace
  - 3-char handles: 26 × 37 × 37 = 35,594 possibilities
  - 4-char handles: 26 × 37 × 37 × 37 = 1,316,978 possibilities
  - Total 3-4 char space: ~1.35M handles — checkable in minutes
  - Many of these belong to obscure, early-adopter channels

The technique:
  1. Generate all possible short handles (3-4 chars)
  2. Resolve each handle to a channel ID via InnerTube /navigation/resolve_url
  3. Handles that resolve → active channels → UU playlist enumeration
  4. Extend to 5-char handles for deeper coverage (48M possibilities)

This catches channels that:
  - Were created early (got short vanity handles)
  - Are too small to appear in search/recommendations
  - Have no cross-links from other channels
  - Have minimal video metadata (no titles, descriptions)
"""

import asyncio
import string
import aiohttp
from config import SSL_CONTEXT, INNERTUBE_API_BASE, INNERTUBE_CLIENT_CONFIG, DEFAULT_TIMEOUT


# Handle charset: letters, digits, underscore, hyphen, period
# Must start with a letter. Case-insensitive, so we only use lowercase.
HANDLE_START_CHARS = string.ascii_lowercase
HANDLE_CHARS = string.ascii_lowercase + string.digits + "_"


def generate_handles(length: int) -> list[str]:
    """
    Generate all possible YouTube handles of a given length.

    Only generates lowercase (handles are case-insensitive).
    First character must be a letter; subsequent can be letter/digit/underscore.
    Hyphens and periods are allowed but rare in short handles — we skip them
    to reduce the search space (can add later for completeness).
    """
    if length < 3:
        return []

    handles = []

    def _build(current: str, remaining: int):
        if remaining == 0:
            handles.append(current)
            return
        charset = HANDLE_START_CHARS if len(current) == 0 else HANDLE_CHARS
        for ch in charset:
            _build(current + ch, remaining - 1)

    _build("", length)
    return handles


async def resolve_handle(
    session: aiohttp.ClientSession,
    handle: str,
) -> str | None:
    """
    Resolve a YouTube handle to its channel ID.

    Uses InnerTube's /navigation/resolve_url endpoint, which is the same
    mechanism YouTube's frontend uses when you navigate to /@username.
    Returns the UC-prefixed channel ID if the handle exists, None otherwise.
    """
    url = f"{INNERTUBE_API_BASE}/navigation/resolve_url"
    payload = {
        "context": INNERTUBE_CLIENT_CONFIG,
        "url": f"https://www.youtube.com/@{handle}",
    }
    headers = {
        "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
        "Origin": "https://www.youtube.com",
        "Referer": "https://www.youtube.com/",
    }

    try:
        async with session.post(
            url, json=payload, headers=headers,
            timeout=aiohttp.ClientTimeout(total=DEFAULT_TIMEOUT),
        ) as resp:
            if resp.status != 200:
                return None
            data = await resp.json()
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return None

    # The response contains a browseEndpoint with the channel's browseId
    def find_channel_id(obj):
        if isinstance(obj, dict):
            browse_id = obj.get("browseId", "")
            if isinstance(browse_id, str) and browse_id.startswith("UC") and len(browse_id) == 24:
                return browse_id
            for v in obj.values():
                result = find_channel_id(v)
                if result:
                    return result
        elif isinstance(obj, list):
            for item in obj:
                result = find_channel_id(item)
                if result:
                    return result
        return None

    return find_channel_id(data)


async def bruteforce_handles(
    handles: list[str],
    concurrency: int = 10,
) -> dict[str, str]:
    """
    Resolve a batch of handles concurrently, returning {handle: channel_id}
    for handles that exist.

    Higher concurrency than comment mining because each request is a single
    lightweight resolve — no pagination needed.
    """
    results = {}
    semaphore = asyncio.Semaphore(concurrency)

    async def _resolve(session, handle):
        async with semaphore:
            channel_id = await resolve_handle(session, handle)
            if channel_id:
                results[handle] = channel_id

    connector = aiohttp.TCPConnector(limit=concurrency * 2, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [_resolve(session, h) for h in handles]
        await asyncio.gather(*tasks)

    return results


async def demo():
    """Demonstrate handle brute-force channel discovery."""
    print("=== Handle Brute-Force Demo ===\n")

    # Test with some known handles first
    known_handles = ["mrbeast", "pewdiepie", "youtube", "google", "tseries", "music"]
    print(f"  Testing {len(known_handles)} known handles...\n")

    connector = aiohttp.TCPConnector(limit=10, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        for handle in known_handles:
            channel_id = await resolve_handle(session, handle)
            status = channel_id if channel_id else "NOT FOUND"
            print(f"    @{handle} → {status}")

    print()

    # Now brute-force a sample of 3-character handles
    sample_3char = generate_handles(3)[:200]  # First 200 of 35,594
    print(f"  Brute-forcing {len(sample_3char)} 3-char handles (sample)...\n")

    found = await bruteforce_handles(sample_3char, concurrency=10)
    print(f"    Found: {len(found)} active channels")
    for handle, channel_id in list(found.items())[:10]:
        print(f"      @{handle} → {channel_id}")

    # Scale projection
    total_3char = len(generate_handles(3))
    hit_rate = len(found) / len(sample_3char) if sample_3char else 0
    print(f"\n=== Scale Projection ===")
    print(f"  3-char handle space: {total_3char:,}")
    print(f"  Sample hit rate: {hit_rate:.1%}")
    print(f"  Estimated 3-char channels: ~{int(total_3char * hit_rate):,}")
    print(f"  4-char handle space: {26 * 37 * 37 * 37:,}")
    print(f"  5-char handle space: {26 * 37**4:,}")
    print(f"  Total 3-5 char: ~{total_3char + 26*37**3 + 26*37**4:,} handles to check")
    print(f"  Each found channel → ~100 videos via UU playlist")


if __name__ == "__main__":
    asyncio.run(demo())
