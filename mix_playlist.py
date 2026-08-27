# mix_playlist.py -- use youtube's auto-generated "Mix" playlists
#
# Every video has an auto-generated mix: playlist ID = "RD" + video_id.
# These give different results than the /next recommendations sidebar --
# more catalog depth, especially for music (audio fingerprint matching
# catches unlabeled covers and remixes). 25-50 videos per mix.

import asyncio
import aiohttp
from innertube import innertube_request, extract_video_ids_from_response, extract_continuation_token
from config import SSL_CONTEXT, DEFAULT_TIMEOUT


def video_id_to_mix_playlist(video_id):
    return f"RD{video_id}"


async def browse_mix(session, video_id, max_pages=2):
    """Browse a video's auto-generated Mix playlist."""
    playlist_id = video_id_to_mix_playlist(video_id)
    all_ids = []

    data = await innertube_request(session, "next", {
        "playlistId": playlist_id,
        "videoId": video_id,
    })
    if not data:
        return all_ids

    all_ids.extend(extract_video_ids_from_response(data))

    for _ in range(max_pages - 1):
        token = extract_continuation_token(data)
        if not token:
            break
        data = await innertube_request(session, "next", {"continuation": token})
        if not data:
            break
        ids = extract_video_ids_from_response(data)
        if not ids:
            break
        all_ids.extend(ids)

    unique = set(all_ids)
    unique.discard(video_id)
    return list(unique)


async def expand_via_mixes(seed_video_ids, concurrency=5, max_pages_per_mix=1):
    """Expand seeds through their Mix playlists."""
    all_ids = set(seed_video_ids)
    stats = {"per_seed_yield": [], "total_seeds": len(seed_video_ids)}
    semaphore = asyncio.Semaphore(concurrency)

    async def _expand(session, vid):
        async with semaphore:
            mix_ids = await browse_mix(session, vid, max_pages=max_pages_per_mix)
            new = set(mix_ids) - all_ids
            all_ids.update(mix_ids)
            stats["per_seed_yield"].append({"seed": vid, "found": len(mix_ids), "new": len(new)})

    connector = aiohttp.TCPConnector(limit=concurrency * 2, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        await asyncio.gather(*[_expand(session, vid) for vid in seed_video_ids])

    return all_ids, stats


async def demo():
    print("=== RD Mix Playlist Demo ===\n")

    seeds = ["dQw4w9WgXcQ", "jNQXAC9IVRw", "kJQP7kiw5Fk", "9bZkp7q19f0", "hTWKbfoikeg"]

    connector = aiohttp.TCPConnector(limit=10, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        total = set(seeds)
        for vid in seeds:
            mix_ids = await browse_mix(session, vid, max_pages=1)
            new = set(mix_ids) - total
            total.update(mix_ids)
            print(f"  RD{vid}: {len(mix_ids)} videos ({len(new)} new)")
            if mix_ids:
                print(f"    Sample: {mix_ids[:5]}")
            print()

    print(f"  Total unique: {len(total)}")
    print(f"  {len(seeds)} seeds -> {len(total)} videos")


if __name__ == "__main__":
    asyncio.run(demo())
