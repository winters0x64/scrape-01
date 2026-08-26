"""
InnerTube API client — YouTube's undocumented internal API.

YouTube's web frontend communicates with its backend through InnerTube, a JSON
API at /youtubei/v1/. Every search result, recommendation, and playlist you see
on youtube.com comes from this API.

Why InnerTube instead of the official Data API v3:
  - Data API v3 has a hard quota of 10,000 units/day (~100 search calls)
  - InnerTube has no published quota — it handles millions of concurrent browser sessions
  - No API key registration required
  - Returns richer data (continuation tokens for infinite pagination)

The tradeoff: InnerTube is undocumented and can change without notice. But for
enumeration at scale, the lack of hard quotas makes it the only viable choice.

Key endpoints:
  /youtubei/v1/search   — search for videos (returns video IDs in results)
  /youtubei/v1/browse   — browse channels, playlists (used for UU playlist enumeration)
  /youtubei/v1/next     — get related/recommended videos (used for graph crawling)

Ref: https://dev.to/0012303/youtube-has-a-hidden-api-heres-how-to-use-it-no-key-no-quotas-3knj
"""

import json
import aiohttp
import asyncio
from config import INNERTUBE_API_BASE, INNERTUBE_CLIENT_CONFIG, DEFAULT_TIMEOUT, SSL_CONTEXT


async def innertube_request(
    session: aiohttp.ClientSession,
    endpoint: str,
    body: dict,
) -> dict | None:
    """
    Make a POST request to an InnerTube endpoint.

    The request body must include a "context" field with client identification.
    YouTube uses this to determine which frontend is making the request.
    We identify as the desktop web client (WEB) — the most permissive client type.
    """
    url = f"{INNERTUBE_API_BASE}/{endpoint}"
    payload = {"context": INNERTUBE_CLIENT_CONFIG, **body}

    headers = {
        "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
        "Origin": "https://www.youtube.com",
        "Referer": "https://www.youtube.com/",
    }

    try:
        async with session.post(
            url,
            json=payload,
            headers=headers,
            timeout=aiohttp.ClientTimeout(total=DEFAULT_TIMEOUT),
        ) as resp:
            if resp.status == 200:
                return await resp.json()
            return None
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return None


def extract_video_ids_from_response(data: dict) -> list[str]:
    """
    Recursively extract all video IDs from an InnerTube API response.

    InnerTube responses are deeply nested JSON. Video IDs appear in various
    renderer objects (videoRenderer, compactVideoRenderer, gridVideoRenderer, etc.)
    under the key "videoId". Rather than parsing each renderer type separately,
    we recursively walk the entire JSON tree and collect every "videoId" value.

    This is intentionally aggressive — we'd rather over-collect and dedup later
    than miss IDs buried in unusual renderer types.
    """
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


def extract_continuation_token(data: dict) -> str | None:
    """
    Extract the continuation token from an InnerTube response.

    Continuation tokens enable pagination through arbitrarily large result sets.
    When present, passing the token in the next request fetches the next page.
    This is how we paginate through a channel's entire upload history (UU playlist)
    or deep search results.
    """
    def _find_token(obj):
        if isinstance(obj, dict):
            if "continuationCommand" in obj:
                return obj["continuationCommand"].get("token")
            if "token" in obj and "continuationEndpoint" in obj.get("continuationCommand", obj):
                pass
            for key in ("nextContinuationData", "continuationEndpoint"):
                if key in obj:
                    sub = obj[key]
                    if isinstance(sub, dict):
                        token = sub.get("token") or sub.get("continuation")
                        if token:
                            return token
            for v in obj.values():
                result = _find_token(v)
                if result:
                    return result
        elif isinstance(obj, list):
            for item in obj:
                result = _find_token(item)
                if result:
                    return result
        return None

    return _find_token(data)


async def search_videos(
    session: aiohttp.ClientSession,
    query: str,
    max_pages: int = 3,
) -> list[str]:
    """
    Search YouTube via InnerTube and collect video IDs from results.

    We use this for systematic enumeration: generate queries programmatically
    (dictionary words, date-prefixed queries, category terms) and collect
    every video ID that appears in the results.

    Each search page returns ~20 video IDs. With continuation tokens we can
    paginate deeper, but YouTube typically caps at ~500 results per query.

    At scale: millions of unique queries × ~100 IDs each = hundreds of millions
    of discovered video IDs. This catches the "discoverable" middle — videos
    with enough metadata to match search queries.
    """
    all_ids = []

    # First page
    data = await innertube_request(session, "search", {
        "query": query,
        "params": "EgIQAQ%3D%3D",  # Filter: Videos only
    })
    if not data:
        return all_ids

    ids = extract_video_ids_from_response(data)
    all_ids.extend(ids)

    # Subsequent pages via continuation
    for _ in range(max_pages - 1):
        token = extract_continuation_token(data)
        if not token:
            break
        data = await innertube_request(session, "search", {
            "continuation": token,
        })
        if not data:
            break
        ids = extract_video_ids_from_response(data)
        all_ids.extend(ids)

    return list(set(all_ids))


async def get_related_videos(
    session: aiohttp.ClientSession,
    video_id: str,
) -> list[str]:
    """
    Get related/recommended videos for a given video ID via InnerTube's /next endpoint.

    This powers the graph crawling strategy: starting from seed videos, we expand
    outward through the recommendation graph. Each video yields 10-20 related IDs.
    BFS through this graph discovers billions of interconnected videos.

    Limitation: the recommendation graph is biased toward popular content.
    Videos with 1 view and no metadata won't appear in anyone's recommendations.
    That's why we need the thumbnail probe for long-tail discovery.
    """
    data = await innertube_request(session, "next", {
        "videoId": video_id,
    })
    if not data:
        return []

    ids = extract_video_ids_from_response(data)
    # Remove the source video itself
    return [vid for vid in set(ids) if vid != video_id]


async def browse_playlist(
    session: aiohttp.ClientSession,
    playlist_id: str,
    max_pages: int = 5,
) -> list[str]:
    """
    Browse a playlist via InnerTube and collect all video IDs.

    This is the engine behind UU playlist enumeration:
      1. Convert channel ID (UCxxxxx) → uploads playlist (UUxxxxx)
      2. Call browse with the UU playlist ID
      3. Paginate through all pages via continuation tokens
      4. Collect every video ID

    A single channel can have thousands of videos. The UU playlist contains
    ALL uploads (videos, shorts, livestreams) in chronological order.
    With 106M+ known channels, this method alone can yield 5-10B video IDs.
    """
    all_ids = []

    # First page
    data = await innertube_request(session, "browse", {
        "browseId": f"VL{playlist_id}",
    })
    if not data:
        return all_ids

    ids = extract_video_ids_from_response(data)
    all_ids.extend(ids)

    # Paginate through all pages
    for _ in range(max_pages - 1):
        token = extract_continuation_token(data)
        if not token:
            break
        data = await innertube_request(session, "browse", {
            "continuation": token,
        })
        if not data:
            break
        ids = extract_video_ids_from_response(data)
        if not ids:
            break
        all_ids.extend(ids)

    return list(set(all_ids))
