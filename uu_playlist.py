# uu_playlist.py -- enumerate a channel's uploads via the UU playlist trick
#
# Every channel (UCxxxxxx) has an auto-generated uploads playlist (UUxxxxxx).
# Just swap the prefix and browse it. Contains ALL public uploads in order.
# TubeCensus found 106M+ channels, so this alone could hit 5-10B video IDs.

import asyncio
import aiohttp
from innertube import browse_playlist, innertube_request, extract_video_ids_from_response, extract_continuation_token
from config import DEFAULT_CONCURRENCY, SSL_CONTEXT


def channel_id_to_uploads_playlist(channel_id):
    """UC... -> UU..."""
    if channel_id.startswith("UC") and len(channel_id) == 24:
        return "UU" + channel_id[2:]
    return None


async def enumerate_channel_videos(session, channel_id, max_pages=50):
    """Get all video IDs from a channel by browsing its UU playlist."""
    playlist_id = channel_id_to_uploads_playlist(channel_id)
    if not playlist_id:
        return []
    return await browse_playlist(session, playlist_id, max_pages=max_pages)


async def enumerate_channels_batch(channel_ids, concurrency=5, max_pages_per_channel=10):
    """Enumerate videos from multiple channels concurrently."""
    semaphore = asyncio.Semaphore(concurrency)
    results = {}

    async def _enumerate(session, channel_id):
        async with semaphore:
            results[channel_id] = await enumerate_channel_videos(
                session, channel_id, max_pages=max_pages_per_channel
            )

    connector = aiohttp.TCPConnector(limit=concurrency * 2, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        await asyncio.gather(*[_enumerate(session, cid) for cid in channel_ids])

    return results


async def discover_channels_from_search(session, query):
    """Search youtube and pull out channel IDs from the results."""
    data = await innertube_request(session, "search", {
        "query": query,
        "params": "EgIQAQ%3D%3D",
    })
    if not data:
        return []

    channel_ids = set()
    def _extract(obj):
        if isinstance(obj, dict):
            bid = obj.get("browseId", "")
            if isinstance(bid, str) and bid.startswith("UC"):
                channel_ids.add(bid)
            for v in obj.values():
                _extract(v)
        elif isinstance(obj, list):
            for item in obj:
                _extract(item)

    _extract(data)
    return list(channel_ids)


async def demo():
    print("=== UU Playlist Enumeration Demo ===\n")

    test_channels = {
        "UCq-Fj5jknLsUf-MWSy4_brA": "T-Series",
        "UCX6OQ3DkcsbYNE6H8uQQuVA": "MrBeast",
        "UCBR8-60-B28hp2BmDPdntcQ": "YouTube",
    }

    connector = aiohttp.TCPConnector(limit=10, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        for channel_id, name in test_channels.items():
            playlist_id = channel_id_to_uploads_playlist(channel_id)
            videos = await enumerate_channel_videos(session, channel_id, max_pages=3)
            print(f"Channel: {name}")
            print(f"  {channel_id} -> {playlist_id}")
            print(f"  Videos (3 pages): {len(videos)}")
            if videos:
                print(f"  Sample: {videos[:5]}")
            print()

        print("=== Channel Discovery from Search ===\n")
        channels = await discover_channels_from_search(session, "python tutorial")
        print(f"  Channels for 'python tutorial': {len(channels)}")
        if channels:
            print(f"  Sample: {channels[:5]}")


if __name__ == "__main__":
    asyncio.run(demo())
