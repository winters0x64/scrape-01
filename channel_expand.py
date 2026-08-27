"""
Channel Graph Expansion — discover unknown channels from known ones.

YouTube channels don't exist in isolation. They link to each other through:
  1. Featured channels — hand-picked by the channel owner, shown on their page
  2. Subscriptions — public subscription lists expose what channels they follow
  3. "Channels you might like" — YouTube's algorithmic channel recommendations

Why this catches long-tail content:
  - Niche communities form clusters (e.g., amateur radio, regional cooking, model trains)
  - One known channel in a cluster leads to dozens of unknown ones via featured/subscriptions
  - These clusters are invisible to search and recommendations but interconnected socially
  - Each discovered channel → UU playlist → all their videos

The strategy:
  1. Start with channels from comment mining, search, or TubeCensus
  2. For each channel, fetch featured channels and subscriptions via InnerTube /browse
  3. YouTube's "channels" tab on a channel page lists featured channels
  4. BFS through the channel graph, not the video graph
  5. Feed all discovered channels into UU playlist enumeration

This complements video-level graph crawling (graph_crawl.py) by operating at
the channel level — one channel link yields ~100 videos instead of ~15.
"""

import asyncio
import aiohttp
from config import SSL_CONTEXT, INNERTUBE_API_BASE, INNERTUBE_CLIENT_CONFIG, DEFAULT_TIMEOUT


async def _innertube_browse(
    session: aiohttp.ClientSession,
    browse_id: str,
    params: str = "",
) -> dict | None:
    """Make a browse request to InnerTube."""
    url = f"{INNERTUBE_API_BASE}/browse"
    payload = {"context": INNERTUBE_CLIENT_CONFIG, "browseId": browse_id}
    if params:
        payload["params"] = params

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
            if resp.status == 200:
                return await resp.json()
    except (aiohttp.ClientError, asyncio.TimeoutError):
        pass
    return None


def _extract_channel_ids(data: dict) -> set[str]:
    """
    Recursively extract all channel IDs (UC-prefixed browseIds) from a response.

    Channel IDs appear in browseEndpoint objects throughout InnerTube responses.
    We collect all of them — featured channels, recommended channels, and any
    other channel references in the response.
    """
    channel_ids = set()

    def walk(obj):
        if isinstance(obj, dict):
            browse_id = obj.get("browseId", "")
            if isinstance(browse_id, str) and browse_id.startswith("UC") and len(browse_id) == 24:
                channel_ids.add(browse_id)
            for v in obj.values():
                walk(v)
        elif isinstance(obj, list):
            for item in obj:
                walk(item)

    walk(data)
    return channel_ids


async def get_featured_channels(
    session: aiohttp.ClientSession,
    channel_id: str,
) -> set[str]:
    """
    Get featured/related channels from a channel's "Channels" tab.

    The "Channels" tab (params="EghjaGFubmVscw%3D%3D") shows channels that
    the owner has manually featured. These are curated links — often to
    collaborators, friends, or related creators in the same niche.

    This is high-signal for long-tail discovery because creators in small
    niches tend to feature each other, forming discoverable clusters.
    """
    # "EghjaGFubmVscw%3D%3D" is the base64-encoded params for the Channels tab
    data = await _innertube_browse(session, channel_id, params="EghjaGFubmVscw%3D%3D")
    if not data:
        return set()

    found = _extract_channel_ids(data)
    found.discard(channel_id)  # Remove self-reference
    return found


async def get_channel_about(
    session: aiohttp.ClientSession,
    channel_id: str,
) -> set[str]:
    """
    Get channel IDs from the About tab.

    The About tab sometimes contains links to other channels,
    particularly for network channels or multi-creator organizations.
    Also captures any channel references in the response metadata.
    """
    # "EgVhYm91dA%3D%3D" is base64 for the About tab
    data = await _innertube_browse(session, channel_id, params="EgVhYm91dA%3D%3D")
    if not data:
        return set()

    found = _extract_channel_ids(data)
    found.discard(channel_id)
    return found


async def get_channel_homepage(
    session: aiohttp.ClientSession,
    channel_id: str,
) -> tuple[set[str], set[str]]:
    """
    Browse a channel's homepage to extract featured channels and video IDs.

    The channel homepage often contains "Featured Channels" shelves and
    video sections. We extract both channel IDs (for graph expansion)
    and video IDs (direct discovery).
    """
    data = await _innertube_browse(session, channel_id)
    if not data:
        return set(), set()

    channels = _extract_channel_ids(data)
    channels.discard(channel_id)

    # Also extract video IDs from the homepage
    video_ids = set()

    def find_videos(obj):
        if isinstance(obj, dict):
            vid = obj.get("videoId", "")
            if isinstance(vid, str) and len(vid) == 11:
                video_ids.add(vid)
            for v in obj.values():
                find_videos(v)
        elif isinstance(obj, list):
            for item in obj:
                find_videos(item)

    find_videos(data)

    return channels, video_ids


async def expand_channel(
    session: aiohttp.ClientSession,
    channel_id: str,
) -> tuple[set[str], set[str]]:
    """
    Expand a single channel — discover all linked channels and video IDs.

    Combines homepage, channels tab, and about tab to maximize discovery.
    Returns (new_channel_ids, video_ids).
    """
    # Run all three in parallel for speed
    homepage_task = get_channel_homepage(session, channel_id)
    featured_task = get_featured_channels(session, channel_id)
    about_task = get_channel_about(session, channel_id)

    (hp_channels, hp_videos), featured, about = await asyncio.gather(
        homepage_task, featured_task, about_task
    )

    all_channels = hp_channels | featured | about
    all_channels.discard(channel_id)

    return all_channels, hp_videos


async def bfs_channel_crawl(
    seed_channels: list[str],
    max_channels: int = 200,
    concurrency: int = 5,
) -> tuple[set[str], set[str]]:
    """
    BFS through the channel graph starting from seed channels.

    Unlike video-level BFS (graph_crawl.py), this operates at the channel level.
    Each expansion step discovers new channels, which are queued for their own
    expansion. The key advantage: each channel found yields ~100 videos via
    UU playlist, compared to ~15 videos from video-level recommendation expansion.

    Returns (all_channel_ids, all_video_ids).
    """
    seen_channels = set(seed_channels)
    all_videos = set()
    queue = list(seed_channels)
    semaphore = asyncio.Semaphore(concurrency)

    connector = aiohttp.TCPConnector(limit=concurrency * 3, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        while queue and len(seen_channels) < max_channels:
            batch = queue[:concurrency]
            queue = queue[concurrency:]

            async def _expand(ch_id):
                async with semaphore:
                    return ch_id, await expand_channel(session, ch_id)

            results = await asyncio.gather(*[_expand(ch) for ch in batch])

            new_in_batch = 0
            for src_id, (new_channels, videos) in results:
                all_videos.update(videos)
                for ch in new_channels:
                    if ch not in seen_channels and len(seen_channels) < max_channels:
                        seen_channels.add(ch)
                        queue.append(ch)
                        new_in_batch += 1

            print(f"  [Channel BFS] Discovered: {len(seen_channels)} channels | "
                  f"Queue: {len(queue)} | New this batch: {new_in_batch}")

    return seen_channels, all_videos


async def demo():
    """Demonstrate channel graph expansion."""
    print("=== Channel Graph Expansion Demo ===\n")

    # Start with well-known channels in different niches
    seed_channels = [
        "UCX6OQ3DkcsbYNE6H8uQQuVA",  # MrBeast
        "UCBR8-60-B28hp2BmDPdntcQ",  # YouTube
        "UC-lHJZR3Gqxm24_Vd_AJ5Yw",  # PewDiePie
    ]

    print(f"  Starting BFS from {len(seed_channels)} seed channels\n")

    channels, videos = await bfs_channel_crawl(
        seed_channels, max_channels=100, concurrency=3
    )

    print(f"\n  Total channels discovered: {len(channels)}")
    print(f"  Total video IDs from homepages: {len(videos)}")
    print(f"  Sample channels: {list(channels - set(seed_channels))[:5]}")

    # Scale projection
    print(f"\n=== Scale Projection ===")
    print(f"  Channels found: {len(channels)}")
    print(f"  UU expansion (~100 videos/channel): ~{len(channels) * 100:,} video IDs")
    print(f"  At scale with 106M seed channels: billions of discovered channels")


if __name__ == "__main__":
    asyncio.run(demo())
