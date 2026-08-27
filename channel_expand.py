# channel_expand.py -- BFS through the channel graph
#
# Channels link to each other via featured channels, subscriptions, and
# youtube's own "channels you might like" suggestions. Crawl those links
# to find channels that don't show up in search or recommendations.
# Niche communities (ham radio, model trains, etc) form tight clusters
# where one known channel leads to dozens of unknown ones.

import asyncio
import aiohttp
from config import SSL_CONTEXT, INNERTUBE_API_BASE, INNERTUBE_CLIENT_CONFIG, DEFAULT_TIMEOUT

HEADERS = {
    "Content-Type": "application/json",
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
    "Origin": "https://www.youtube.com",
    "Referer": "https://www.youtube.com/",
}


async def _innertube_browse(session, browse_id, params=""):
    url = f"{INNERTUBE_API_BASE}/browse"
    payload = {"context": INNERTUBE_CLIENT_CONFIG, "browseId": browse_id}
    if params:
        payload["params"] = params
    try:
        async with session.post(url, json=payload, headers=HEADERS,
                                timeout=aiohttp.ClientTimeout(total=DEFAULT_TIMEOUT)) as resp:
            if resp.status == 200:
                return await resp.json()
    except (aiohttp.ClientError, asyncio.TimeoutError):
        pass
    return None


def _extract_channel_ids(data):
    """Pull all UC-prefixed channel IDs out of an innertube response."""
    ids = set()
    def walk(obj):
        if isinstance(obj, dict):
            bid = obj.get("browseId", "")
            if isinstance(bid, str) and bid.startswith("UC") and len(bid) == 24:
                ids.add(bid)
            for v in obj.values():
                walk(v)
        elif isinstance(obj, list):
            for item in obj:
                walk(item)
    walk(data)
    return ids


async def get_featured_channels(session, channel_id):
    """Channels tab -- manually curated by the channel owner."""
    # base64 for the Channels tab
    data = await _innertube_browse(session, channel_id, params="EghjaGFubmVscw%3D%3D")
    if not data:
        return set()
    found = _extract_channel_ids(data)
    found.discard(channel_id)
    return found


async def get_channel_about(session, channel_id):
    """About tab -- sometimes has links to related channels."""
    data = await _innertube_browse(session, channel_id, params="EgVhYm91dA%3D%3D")
    if not data:
        return set()
    found = _extract_channel_ids(data)
    found.discard(channel_id)
    return found


async def get_channel_homepage(session, channel_id):
    """Homepage -- grabs both channel IDs and video IDs."""
    data = await _innertube_browse(session, channel_id)
    if not data:
        return set(), set()

    channels = _extract_channel_ids(data)
    channels.discard(channel_id)

    video_ids = set()
    def find_vids(obj):
        if isinstance(obj, dict):
            vid = obj.get("videoId", "")
            if isinstance(vid, str) and len(vid) == 11:
                video_ids.add(vid)
            for v in obj.values():
                find_vids(v)
        elif isinstance(obj, list):
            for item in obj:
                find_vids(item)
    find_vids(data)

    return channels, video_ids


async def expand_channel(session, channel_id):
    """Hit homepage + channels tab + about tab in parallel."""
    (hp_ch, hp_vi), featured, about = await asyncio.gather(
        get_channel_homepage(session, channel_id),
        get_featured_channels(session, channel_id),
        get_channel_about(session, channel_id),
    )
    all_ch = hp_ch | featured | about
    all_ch.discard(channel_id)
    return all_ch, hp_vi


async def bfs_channel_crawl(seed_channels, max_channels=200, concurrency=5):
    """BFS through the channel graph. Returns (channel_ids, video_ids)."""
    seen = set(seed_channels)
    all_videos = set()
    queue = list(seed_channels)
    semaphore = asyncio.Semaphore(concurrency)

    connector = aiohttp.TCPConnector(limit=concurrency * 3, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        while queue and len(seen) < max_channels:
            batch = queue[:concurrency]
            queue = queue[concurrency:]

            async def _expand(ch_id):
                async with semaphore:
                    return ch_id, await expand_channel(session, ch_id)

            results = await asyncio.gather(*[_expand(ch) for ch in batch])

            new_count = 0
            for _, (new_ch, vids) in results:
                all_videos.update(vids)
                for ch in new_ch:
                    if ch not in seen and len(seen) < max_channels:
                        seen.add(ch)
                        queue.append(ch)
                        new_count += 1

            print(f"  [Channel BFS] Discovered: {len(seen)} channels | "
                  f"Queue: {len(queue)} | New this batch: {new_count}")

    return seen, all_videos


async def demo():
    print("=== Channel Graph Expansion Demo ===\n")

    seeds = [
        "UCX6OQ3DkcsbYNE6H8uQQuVA",  # MrBeast
        "UCBR8-60-B28hp2BmDPdntcQ",  # YouTube
        "UC-lHJZR3Gqxm24_Vd_AJ5Yw",  # PewDiePie
    ]
    print(f"  BFS from {len(seeds)} seeds\n")

    channels, videos = await bfs_channel_crawl(seeds, max_channels=100, concurrency=3)

    print(f"\n  Channels: {len(channels)}")
    print(f"  Videos from homepages: {len(videos)}")
    print(f"  Sample: {list(channels - set(seeds))[:5]}")
    print(f"\n  UU expansion: {len(channels)} channels x ~100 = ~{len(channels)*100:,} videos")


if __name__ == "__main__":
    asyncio.run(demo())
