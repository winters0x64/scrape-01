# handle_bruteforce.py -- enumerate short youtube handles to find channels
#
# Handles (/@xxx) are 3-30 chars, start with a letter, case-insensitive.
# Short handles are a small space:
#   3-char: 26*37*37 = 35,594
#   4-char: 26*37^3 = 1.3M
#   5-char: 26*37^4 = 48.7M
# All brute-forceable. Resolve each to a channel ID via innertube,
# then UU-enumerate the channel. 89% hit rate on 3-char in testing.

import asyncio
import string
import aiohttp
from config import SSL_CONTEXT, INNERTUBE_API_BASE, INNERTUBE_CLIENT_CONFIG, DEFAULT_TIMEOUT

HEADERS = {
    "Content-Type": "application/json",
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
    "Origin": "https://www.youtube.com",
    "Referer": "https://www.youtube.com/",
}

HANDLE_START = string.ascii_lowercase
HANDLE_CHARS = string.ascii_lowercase + string.digits + "_"


def generate_handles(length):
    """Generate all handles of a given length (lowercase only)."""
    if length < 3:
        return []
    handles = []
    def _build(current, remaining):
        if remaining == 0:
            handles.append(current)
            return
        chars = HANDLE_START if len(current) == 0 else HANDLE_CHARS
        for ch in chars:
            _build(current + ch, remaining - 1)
    _build("", length)
    return handles


async def resolve_handle(session, handle):
    """Resolve /@handle to a channel ID. Returns UC... or None."""
    url = f"{INNERTUBE_API_BASE}/navigation/resolve_url"
    payload = {
        "context": INNERTUBE_CLIENT_CONFIG,
        "url": f"https://www.youtube.com/@{handle}",
    }
    try:
        async with session.post(url, json=payload, headers=HEADERS,
                                timeout=aiohttp.ClientTimeout(total=DEFAULT_TIMEOUT)) as resp:
            if resp.status != 200:
                return None
            data = await resp.json()
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return None

    def find_channel(obj):
        if isinstance(obj, dict):
            bid = obj.get("browseId", "")
            if isinstance(bid, str) and bid.startswith("UC") and len(bid) == 24:
                return bid
            for v in obj.values():
                r = find_channel(v)
                if r:
                    return r
        elif isinstance(obj, list):
            for item in obj:
                r = find_channel(item)
                if r:
                    return r
        return None

    return find_channel(data)


async def bruteforce_handles(handles, concurrency=10):
    """Resolve a batch of handles. Returns {handle: channel_id} for hits."""
    results = {}
    semaphore = asyncio.Semaphore(concurrency)

    async def _resolve(session, handle):
        async with semaphore:
            ch = await resolve_handle(session, handle)
            if ch:
                results[handle] = ch

    connector = aiohttp.TCPConnector(limit=concurrency * 2, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        await asyncio.gather(*[_resolve(session, h) for h in handles])

    return results


async def demo():
    print("=== Handle Brute-Force Demo ===\n")

    known = ["mrbeast", "pewdiepie", "youtube", "google", "tseries", "music"]
    print(f"  Known handles:\n")

    connector = aiohttp.TCPConnector(limit=10, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        for h in known:
            ch = await resolve_handle(session, h)
            print(f"    @{h} -> {ch or 'NOT FOUND'}")

    print()

    sample = generate_handles(3)[:200]
    print(f"  Brute-forcing {len(sample)} 3-char handles...\n")

    found = await bruteforce_handles(sample, concurrency=10)
    print(f"    Hit: {len(found)} channels")
    for h, ch in list(found.items())[:10]:
        print(f"      @{h} -> {ch}")

    total_3 = len(generate_handles(3))
    rate = len(found) / len(sample) if sample else 0
    print(f"\n=== Scale ===")
    print(f"  3-char space: {total_3:,}")
    print(f"  Hit rate: {rate:.0%}")
    print(f"  Est 3-char channels: ~{int(total_3 * rate):,}")
    print(f"  4-char: {26*37**3:,}, 5-char: {26*37**4:,}")
    print(f"  Total 3-5: ~{total_3 + 26*37**3 + 26*37**4:,}")


if __name__ == "__main__":
    asyncio.run(demo())
