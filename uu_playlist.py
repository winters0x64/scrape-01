"""
UU Playlist Enumeration — channel-to-video expansion.

Every YouTube channel has a hidden "uploads" playlist. Its ID is derived from
the channel ID by replacing the "UC" prefix with "UU":
    Channel:  UCxxxxxxxxxxxxxxxxxxxxxx
    Uploads:  UUxxxxxxxxxxxxxxxxxxxxxx

This playlist is auto-maintained by YouTube and contains ALL public uploads
(long-form videos, Shorts, livestream VODs) in chronological order. It cannot
be edited or deleted by the channel owner.

Why this is the highest-yield discovery method:
  - TubeCensus (2025) found 106M+ unique YouTube channels from Internet Archive data
  - Average channel has ~100 videos → 106M × 100 = ~10B video IDs
  - The UU playlist gives us EVERY video a channel has ever published
  - Even channels with 1 subscriber and 1 video are included if we have their ID
  - No API key needed — uses InnerTube browse endpoint

The pipeline at scale:
  1. Source channel IDs (Internet Archive, Common Crawl, YouTube search)
  2. Convert each to UU playlist ID
  3. Paginate through the playlist via InnerTube
  4. Collect and dedup all video IDs

Ref: https://www.codegenes.net/blog/youtube-channel-and-playlist-id-prefixes/
Ref: https://arxiv.org/html/2605.06999 (TubeCensus methodology)
"""

import asyncio
import aiohttp
from innertube import browse_playlist, innertube_request, extract_video_ids_from_response, extract_continuation_token
from config import DEFAULT_CONCURRENCY, SSL_CONTEXT


def channel_id_to_uploads_playlist(channel_id: str) -> str | None:
    """
    Convert a YouTube channel ID to its uploads playlist ID.

    Channel IDs start with "UC" followed by 22 base64 characters.
    The uploads playlist uses the same suffix but with "UU" prefix.

    This works because YouTube internally uses the same 22-char identifier
    for both the channel and its associated system playlists. The 2-char
    prefix just selects which playlist type:
      UC = "User Channel" (the channel page)
      UU = "User Uploads" (all uploads playlist)
      UL = "User Likes" (liked videos)
      etc.
    """
    if channel_id.startswith("UC") and len(channel_id) == 24:
        return "UU" + channel_id[2:]
    return None


async def enumerate_channel_videos(
    session: aiohttp.ClientSession,
    channel_id: str,
    max_pages: int = 50,
) -> list[str]:
    """
    Get ALL video IDs from a channel by browsing its UU (uploads) playlist.

    We paginate through the entire playlist using InnerTube continuation tokens.
    Each page returns ~30-100 video IDs. A channel with 5,000 videos requires
    ~50-170 pages.

    max_pages caps the pagination to prevent runaway requests on channels with
    hundreds of thousands of videos (like music labels or news channels).
    In production this would be unlimited.
    """
    playlist_id = channel_id_to_uploads_playlist(channel_id)
    if not playlist_id:
        return []

    return await browse_playlist(session, playlist_id, max_pages=max_pages)


async def enumerate_channels_batch(
    channel_ids: list[str],
    concurrency: int = 5,
    max_pages_per_channel: int = 10,
) -> dict[str, list[str]]:
    """
    Enumerate videos from multiple channels concurrently.

    Lower concurrency than thumbnail probing because each channel requires
    multiple sequential requests (pagination). We don't want to overwhelm
    InnerTube with too many concurrent paginating sessions.

    Returns a dict of {channel_id: [video_ids]}.
    """
    semaphore = asyncio.Semaphore(concurrency)
    results = {}

    async def _enumerate(session, channel_id):
        async with semaphore:
            videos = await enumerate_channel_videos(session, channel_id, max_pages=max_pages_per_channel)
            results[channel_id] = videos

    connector = aiohttp.TCPConnector(limit=concurrency * 2, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [_enumerate(session, cid) for cid in channel_ids]
        await asyncio.gather(*tasks)

    return results


async def discover_channels_from_search(
    session: aiohttp.ClientSession,
    query: str,
) -> list[str]:
    """
    Discover channel IDs by searching YouTube.

    InnerTube search results include channel information in video renderers.
    We extract channel IDs from the "browseId" field of channel links in
    search results. This bootstraps our channel list for UU enumeration.

    Combined with Common Crawl and Internet Archive channel URLs, this gives
    us a comprehensive seed set of channels to enumerate.
    """
    data = await innertube_request(session, "search", {
        "query": query,
        "params": "EgIQAQ%3D%3D",  # Videos only
    })
    if not data:
        return []

    channel_ids = set()

    def _extract_channels(obj):
        if isinstance(obj, dict):
            browse_id = obj.get("browseId", "")
            if isinstance(browse_id, str) and browse_id.startswith("UC"):
                channel_ids.add(browse_id)
            for v in obj.values():
                _extract_channels(v)
        elif isinstance(obj, list):
            for item in obj:
                _extract_channels(item)

    _extract_channels(data)
    return list(channel_ids)


async def demo():
    """Demonstrate UU playlist enumeration with a well-known channel."""
    print("=== UU Playlist Enumeration Demo ===\n")

    # Test channels (well-known, public)
    test_channels = {
        "UCq-Fj5jknLsUf-MWSy4_brA": "T-Series",
        "UCX6OQ3DkcsbYNE6H8uQQuVA": "MrBeast",
        "UCBR8-60-B28hp2BmDPdntcQ": "YouTube",
    }

    connector = aiohttp.TCPConnector(limit=10, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        for channel_id, name in test_channels.items():
            playlist_id = channel_id_to_uploads_playlist(channel_id)
            print(f"Channel: {name}")
            print(f"  Channel ID:  {channel_id}")
            print(f"  Playlist ID: {playlist_id}")

            videos = await enumerate_channel_videos(session, channel_id, max_pages=3)
            print(f"  Videos found (first 3 pages): {len(videos)}")
            if videos:
                print(f"  Sample IDs: {videos[:5]}")
            print()

        # Also demonstrate channel discovery from search
        print("=== Channel Discovery from Search ===\n")
        channels = await discover_channels_from_search(session, "python tutorial")
        print(f"  Channels found for 'python tutorial': {len(channels)}")
        if channels:
            print(f"  Sample channel IDs: {channels[:5]}")


if __name__ == "__main__":
    asyncio.run(demo())
