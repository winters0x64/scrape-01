# innertube.py -- youtube's internal API
#
# The web frontend talks to /youtubei/v1/{search,browse,next}.
# No API key, no quota (unlike Data API v3 which caps at 10k units/day).
# Undocumented but stable enough -- it can't change without breaking youtube.com.

import json
import aiohttp
import asyncio
from config import INNERTUBE_API_BASE, INNERTUBE_CLIENT_CONFIG, DEFAULT_TIMEOUT, SSL_CONTEXT

HEADERS = {
    "Content-Type": "application/json",
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
    "Origin": "https://www.youtube.com",
    "Referer": "https://www.youtube.com/",
}


async def innertube_request(session, endpoint, body):
    """POST to an innertube endpoint. Returns parsed JSON or None."""
    url = f"{INNERTUBE_API_BASE}/{endpoint}"
    payload = {"context": INNERTUBE_CLIENT_CONFIG, **body}
    try:
        async with session.post(url, json=payload, headers=HEADERS,
                                timeout=aiohttp.ClientTimeout(total=DEFAULT_TIMEOUT)) as resp:
            if resp.status == 200:
                return await resp.json()
    except (aiohttp.ClientError, asyncio.TimeoutError):
        pass
    return None


def extract_video_ids_from_response(data):
    """Walk the entire JSON tree and grab every videoId field."""
    video_ids = []
    def _walk(obj):
        if isinstance(obj, dict):
            if "videoId" in obj:
                video_ids.append(obj["videoId"])
            for v in obj.values():
                _walk(v)
        elif isinstance(obj, list):
            for item in obj:
                _walk(item)
    _walk(data)
    return video_ids


def extract_continuation_token(data):
    """Find a continuation token for pagination."""
    def _find(obj):
        if isinstance(obj, dict):
            if "continuationCommand" in obj:
                return obj["continuationCommand"].get("token")
            for key in ("nextContinuationData", "continuationEndpoint"):
                if key in obj:
                    sub = obj[key]
                    if isinstance(sub, dict):
                        token = sub.get("token") or sub.get("continuation")
                        if token:
                            return token
            for v in obj.values():
                result = _find(v)
                if result:
                    return result
        elif isinstance(obj, list):
            for item in obj:
                result = _find(item)
                if result:
                    return result
        return None
    return _find(data)


async def search_videos(session, query, max_pages=3):
    """Search youtube and collect video IDs from results."""
    all_ids = []

    data = await innertube_request(session, "search", {
        "query": query,
        "params": "EgIQAQ%3D%3D",  # filter: videos only
    })
    if not data:
        return all_ids

    all_ids.extend(extract_video_ids_from_response(data))

    for _ in range(max_pages - 1):
        token = extract_continuation_token(data)
        if not token:
            break
        data = await innertube_request(session, "search", {"continuation": token})
        if not data:
            break
        all_ids.extend(extract_video_ids_from_response(data))

    return list(set(all_ids))


async def get_related_videos(session, video_id):
    """Get recommended videos for a given video via /next."""
    data = await innertube_request(session, "next", {"videoId": video_id})
    if not data:
        return []
    ids = extract_video_ids_from_response(data)
    return [vid for vid in set(ids) if vid != video_id]


async def browse_playlist(session, playlist_id, max_pages=5):
    """Paginate through a playlist and collect all video IDs."""
    all_ids = []

    data = await innertube_request(session, "browse", {"browseId": f"VL{playlist_id}"})
    if not data:
        return all_ids
    all_ids.extend(extract_video_ids_from_response(data))

    for _ in range(max_pages - 1):
        token = extract_continuation_token(data)
        if not token:
            break
        data = await innertube_request(session, "browse", {"continuation": token})
        if not data:
            break
        ids = extract_video_ids_from_response(data)
        if not ids:
            break
        all_ids.extend(ids)

    return list(set(all_ids))
