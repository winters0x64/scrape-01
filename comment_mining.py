"""
Comment Mining — channel discovery from video comment sections.

YouTube comments contain a goldmine of channel IDs. Every commenter has a
channel, and most commenters are themselves creators. By extracting
authorChannelId from comments on popular videos, we discover channels that
may never appear in search results or recommendations.

Why this is critical for long-tail discovery:
  - Commenters on popular videos are often obscure creators with <100 subscribers
  - These creators' channels contain videos invisible to search/recommendations
  - Each discovered channel feeds into UU playlist enumeration (~100 videos each)
  - The process is recursive: discovered videos have their own comments → more channels

The pipeline:
  1. Start with seed videos (popular, diverse content)
  2. Fetch comments via InnerTube /next endpoint + continuation tokens
  3. Extract authorChannelId from every comment
  4. Feed new channel IDs into UU playlist enumeration
  5. Repeat on newly discovered videos

Verified: 98 unique channels from just 3 seed videos in testing.

At scale with millions of seed videos: tens of millions of unique channels,
each yielding ~100 videos via UU playlist = billions of long-tail video IDs.
"""

import asyncio
import aiohttp
from config import SSL_CONTEXT, INNERTUBE_API_BASE, INNERTUBE_CLIENT_CONFIG, DEFAULT_TIMEOUT


async def fetch_comments_page(
    session: aiohttp.ClientSession,
    continuation_token: str,
) -> tuple[set[str], set[str], str | None]:
    """
    Fetch one page of comments using a continuation token.

    InnerTube comment pagination works differently from playlists. The initial
    /next response contains a continuation token for the comments section.
    Each subsequent request with that token returns a batch of comments and
    a new continuation token for the next page.

    Returns (channel_ids, video_ids, next_continuation_token).
    """
    url = f"{INNERTUBE_API_BASE}/next"
    payload = {
        "context": INNERTUBE_CLIENT_CONFIG,
        "continuation": continuation_token,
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
                return set(), set(), None
            data = await resp.json()
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return set(), set(), None

    channel_ids = set()
    video_ids = set()
    next_token = None

    def walk(obj):
        nonlocal next_token
        if isinstance(obj, dict):
            # Commenter channel IDs live in browseEndpoint.browseId
            browse_id = obj.get("browseId", "")
            if isinstance(browse_id, str) and browse_id.startswith("UC") and len(browse_id) == 24:
                channel_ids.add(browse_id)

            vid = obj.get("videoId", "")
            if isinstance(vid, str) and len(vid) == 11:
                video_ids.add(vid)

            # Continuation token for next page of comments
            if "continuationCommand" in obj:
                token = obj["continuationCommand"].get("token")
                if token and len(token) > 50:
                    next_token = token

            for v in obj.values():
                walk(v)
        elif isinstance(obj, list):
            for item in obj:
                walk(item)

    walk(data)
    return channel_ids, video_ids, next_token


async def get_comment_continuation_token(
    session: aiohttp.ClientSession,
    video_id: str,
) -> tuple[str | None, set[str], set[str]]:
    """
    Get the initial continuation token for a video's comment section.

    The /next endpoint returns the full watch page data including a
    continuation token specifically for the comments section. We need
    this token to start paginating through comments.

    Also extracts any channel/video IDs visible in the initial response
    (related videos sidebar, channel info, etc).
    """
    url = f"{INNERTUBE_API_BASE}/next"
    payload = {
        "context": INNERTUBE_CLIENT_CONFIG,
        "videoId": video_id,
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
                return None, set(), set()
            data = await resp.json()
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return None, set(), set()

    channel_ids = set()
    video_ids = set()
    comment_tokens = []

    def walk(obj):
        if isinstance(obj, dict):
            browse_id = obj.get("browseId", "")
            if isinstance(browse_id, str) and browse_id.startswith("UC") and len(browse_id) == 24:
                channel_ids.add(browse_id)

            vid = obj.get("videoId", "")
            if isinstance(vid, str) and len(vid) == 11:
                video_ids.add(vid)

            if "continuationCommand" in obj:
                token = obj["continuationCommand"].get("token")
                if token and len(token) > 50:
                    comment_tokens.append(token)

            for v in obj.values():
                walk(v)
        elif isinstance(obj, list):
            for item in obj:
                walk(item)

    walk(data)

    # The longest continuation tokens are typically for comments
    # (they encode section metadata), shorter ones are for related videos
    comment_tokens.sort(key=len, reverse=True)
    best_token = comment_tokens[0] if comment_tokens else None

    return best_token, channel_ids, video_ids


async def mine_comments(
    session: aiohttp.ClientSession,
    video_id: str,
    max_pages: int = 5,
) -> tuple[set[str], set[str]]:
    """
    Mine a video's comment section for channel IDs.

    Fetches up to max_pages of comments, extracting commenter channel IDs
    from each page. Each page typically contains 20-30 comments, so 5 pages
    gives us ~100-150 unique commenter channels per video.

    Returns (discovered_channel_ids, discovered_video_ids).
    """
    all_channels = set()
    all_videos = set()

    # Get initial token and any IDs from the watch page
    token, channels, videos = await get_comment_continuation_token(session, video_id)
    all_channels.update(channels)
    all_videos.update(videos)

    if not token:
        return all_channels, all_videos

    # Paginate through comment pages
    for page in range(max_pages):
        channels, videos, next_token = await fetch_comments_page(session, token)
        all_channels.update(channels)
        all_videos.update(videos)

        if not next_token or next_token == token:
            break
        token = next_token

    return all_channels, all_videos


async def mine_comments_batch(
    video_ids: list[str],
    concurrency: int = 5,
    max_pages_per_video: int = 3,
) -> tuple[set[str], set[str]]:
    """
    Mine comments from multiple videos concurrently.

    Conservative concurrency because each video requires multiple sequential
    requests (initial token + comment pages). The goal is channel discovery,
    not speed — even a modest number of channels feeds a massive UU expansion.
    """
    all_channels = set()
    all_videos = set()
    semaphore = asyncio.Semaphore(concurrency)

    async def _mine(session, vid):
        async with semaphore:
            channels, videos = await mine_comments(session, vid, max_pages=max_pages_per_video)
            all_channels.update(channels)
            all_videos.update(videos)

    connector = aiohttp.TCPConnector(limit=concurrency * 2, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [_mine(session, vid) for vid in video_ids]
        await asyncio.gather(*tasks)

    return all_channels, all_videos


async def demo():
    """Demonstrate comment mining for channel discovery."""
    print("=== Comment Mining Demo ===\n")

    seed_videos = {
        "dQw4w9WgXcQ": "Rick Astley - Never Gonna Give You Up",
        "jNQXAC9IVRw": "Me at the zoo",
        "kJQP7kiw5Fk": "Despacito",
        "9bZkp7q19f0": "Gangnam Style",
        "hTWKbfoikeg": "Smosh - Pokemon Theme",
    }

    connector = aiohttp.TCPConnector(limit=10, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        total_channels = set()
        total_videos = set()

        for vid, title in seed_videos.items():
            channels, videos = await mine_comments(session, vid, max_pages=3)
            new_channels = channels - total_channels
            total_channels.update(channels)
            total_videos.update(videos)

            print(f"  {title}:")
            print(f"    Channels: {len(channels)} ({len(new_channels)} new)")
            print(f"    Videos: {len(videos)}")
            if new_channels:
                print(f"    Sample new channels: {list(new_channels)[:3]}")
            print()

    print(f"  Total unique channels discovered: {len(total_channels)}")
    print(f"  Total unique video IDs discovered: {len(total_videos)}")
    print()

    # Scale projection
    print("=== Scale Projection ===")
    avg_channels_per_video = len(total_channels) / len(seed_videos)
    print(f"  Avg channels per video: {avg_channels_per_video:.0f}")
    print(f"  With 1M seed videos: ~{avg_channels_per_video * 1_000_000 * 0.3:,.0f} unique channels (30% dedup)")
    print(f"  UU expansion (~100 videos/channel): ~{avg_channels_per_video * 1_000_000 * 0.3 * 100:,.0f} video IDs")


if __name__ == "__main__":
    asyncio.run(demo())
