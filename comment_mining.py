# comment_mining.py -- find channels by scraping who comments on videos
#
# Every commenter has a channel. Popular videos have 50K+ comments from
# unique creators, many of them small channels invisible to search/recs.
# Feed discovered channel IDs into UU playlist enumeration.
#
# Two approaches:
#   1. Watch page -> ytInitialData -> comment continuation -> /next
#      Gets actual commenter channel IDs. Requires residential IP --
#      YouTube forces Restricted Mode on datacenter IPs, hiding comments.
#
#   2. /next with videoId (fallback) -> recommendation sidebar channels
#      Always works but only gets channels from recs, not commenters.
#      Still useful: ~80 channels per video from recommendations.
#
# Comment data format changed in 2024:
#   Old: commentRenderer -> authorEndpoint -> browseEndpoint -> browseId
#   New: frameworkUpdates.entityBatchUpdate.mutations[].payload
#        .commentEntityPayload.author.channelId

import re
import json
import asyncio
import aiohttp
from config import SSL_CONTEXT, INNERTUBE_API_BASE, INNERTUBE_CLIENT_CONFIG, DEFAULT_TIMEOUT

BROWSER_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "none",
}

API_HEADERS = {
    "Content-Type": "application/json",
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Origin": "https://www.youtube.com",
    "Referer": "https://www.youtube.com/",
}

YT_INITIAL_DATA_RE = re.compile(r'var\s+ytInitialData\s*=\s*(\{.+?\})\s*;', re.DOTALL)


def _find_comment_token_from_ytdata(yt_data):
    """Extract comment continuation token from ytInitialData."""
    try:
        contents = yt_data["contents"]["twoColumnWatchNextResults"]["results"]["results"]["contents"]
    except (KeyError, TypeError):
        return None

    for item in contents:
        isr = item.get("itemSectionRenderer", {})
        if isr.get("sectionIdentifier") != "comment-item-section":
            continue
        for sub in isr.get("contents", []):
            cont = sub.get("continuationItemRenderer", {})
            token = cont.get("continuationEndpoint", {}).get("continuationCommand", {}).get("token", "")
            if token:
                return token
    return None


def _extract_channels_from_comments(data):
    """Pull channel IDs from comment API response (both old and new format)."""
    channels = set()

    # new format (2024+): frameworkUpdates.entityBatchUpdate.mutations
    try:
        mutations = data.get("frameworkUpdates", {}).get("entityBatchUpdate", {}).get("mutations", [])
        for m in mutations:
            cep = m.get("payload", {}).get("commentEntityPayload", {})
            if not cep:
                continue
            cid = cep.get("author", {}).get("channelId", "")
            if cid and cid.startswith("UC") and len(cid) == 24:
                channels.add(cid)
    except (AttributeError, TypeError):
        pass

    # old format: commentRenderer
    def walk_old(obj):
        if isinstance(obj, dict):
            cr = obj.get("commentRenderer", {})
            if cr:
                bid = cr.get("authorEndpoint", {}).get("browseEndpoint", {}).get("browseId", "")
                if bid and bid.startswith("UC") and len(bid) == 24:
                    channels.add(bid)
            for v in obj.values():
                walk_old(v)
        elif isinstance(obj, list):
            for item in obj:
                walk_old(item)

    walk_old(data)
    return channels


def _extract_next_continuation(data):
    """Find the next continuation token in a /next response."""
    token = None

    def walk(obj):
        nonlocal token
        if isinstance(obj, dict):
            if "continuationCommand" in obj:
                t = obj["continuationCommand"].get("token", "")
                if t and len(t) > 50:
                    token = t
            for v in obj.values():
                walk(v)
        elif isinstance(obj, list):
            for item in obj:
                walk(item)

    walk(data)
    return token


def _walk_for_ids(data):
    """Recursively collect all UC channel IDs and video IDs from a response."""
    channels = set()
    videos = set()

    def walk(obj):
        if isinstance(obj, dict):
            bid = obj.get("browseId", "")
            if isinstance(bid, str) and bid.startswith("UC") and len(bid) == 24:
                channels.add(bid)
            vid = obj.get("videoId", "")
            if isinstance(vid, str) and len(vid) == 11:
                videos.add(vid)
            for v in obj.values():
                walk(v)
        elif isinstance(obj, list):
            for item in obj:
                walk(item)

    walk(data)
    return channels, videos


async def _get_comment_token_from_watch_page(session, video_id):
    """Fetch the watch page HTML and extract the comment continuation token.
    Returns (token, channels_from_recs, videos_from_recs).
    Returns (None, ...) if Restricted Mode blocks comments."""
    url = f"https://www.youtube.com/watch?v={video_id}"
    try:
        async with session.get(url, headers=BROWSER_HEADERS,
                               timeout=aiohttp.ClientTimeout(total=15)) as resp:
            if resp.status != 200:
                return None, set(), set()
            html = await resp.text()
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return None, set(), set()

    match = YT_INITIAL_DATA_RE.search(html)
    if not match:
        return None, set(), set()

    try:
        yt_data = json.loads(match.group(1))
    except json.JSONDecodeError:
        return None, set(), set()

    channels, videos = _walk_for_ids(yt_data)
    token = _find_comment_token_from_ytdata(yt_data)
    return token, channels, videos


async def _follow_comment_continuation(session, token, max_pages=5):
    """Follow comment continuation tokens to collect commenter channels."""
    all_channels = set()

    for _ in range(max_pages):
        url = f"{INNERTUBE_API_BASE}/next"
        payload = {"context": INNERTUBE_CLIENT_CONFIG, "continuation": token}
        try:
            async with session.post(url, json=payload, headers=API_HEADERS,
                                    timeout=aiohttp.ClientTimeout(total=DEFAULT_TIMEOUT)) as resp:
                if resp.status != 200:
                    break
                data = await resp.json()
        except (aiohttp.ClientError, asyncio.TimeoutError):
            break

        channels = _extract_channels_from_comments(data)
        all_channels.update(channels)

        next_token = _extract_next_continuation(data)
        if not next_token or next_token == token:
            break
        token = next_token

    return all_channels


async def _get_rec_channels_via_next(session, video_id):
    """Fallback: call /next with videoId to get recommendation channels.
    Doesn't get actual commenters but still finds ~80 channels per video."""
    url = f"{INNERTUBE_API_BASE}/next"
    payload = {"context": INNERTUBE_CLIENT_CONFIG, "videoId": video_id}
    try:
        async with session.post(url, json=payload, headers=API_HEADERS,
                                timeout=aiohttp.ClientTimeout(total=DEFAULT_TIMEOUT)) as resp:
            if resp.status != 200:
                return set(), set()
            data = await resp.json()
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return set(), set()

    channels, videos = _walk_for_ids(data)

    # also follow one continuation token from recs for more channels
    tokens = []

    def find_tokens(obj):
        if isinstance(obj, dict):
            if "continuationCommand" in obj:
                t = obj["continuationCommand"].get("token", "")
                if t and len(t) > 50:
                    tokens.append(t)
            for v in obj.values():
                find_tokens(v)
        elif isinstance(obj, list):
            for item in obj:
                find_tokens(item)

    find_tokens(data)

    if tokens:
        # follow the longest token (usually comment/rec related)
        tokens.sort(key=len, reverse=True)
        more_ch, more_vi, _ = await _follow_continuation_once(session, tokens[0])
        channels.update(more_ch)
        videos.update(more_vi)

    return channels, videos


async def _follow_continuation_once(session, token):
    """Follow a single continuation token and extract IDs."""
    url = f"{INNERTUBE_API_BASE}/next"
    payload = {"context": INNERTUBE_CLIENT_CONFIG, "continuation": token}
    try:
        async with session.post(url, json=payload, headers=API_HEADERS,
                                timeout=aiohttp.ClientTimeout(total=DEFAULT_TIMEOUT)) as resp:
            if resp.status != 200:
                return set(), set(), None
            data = await resp.json()
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return set(), set(), None

    channels, videos = _walk_for_ids(data)
    next_token = _extract_next_continuation(data)
    return channels, videos, next_token


async def mine_comments(session, video_id, max_pages=5):
    """Mine a video for channel IDs.
    Tries watch-page comment extraction first (needs residential IP),
    falls back to recommendation channel extraction."""
    all_channels = set()
    all_videos = set()

    # try the real approach: watch page -> comment continuation
    token, page_channels, page_videos = await _get_comment_token_from_watch_page(session, video_id)
    all_channels.update(page_channels)
    all_videos.update(page_videos)

    if token:
        comment_channels = await _follow_comment_continuation(session, token, max_pages=max_pages)
        all_channels.update(comment_channels)
        return all_channels, all_videos

    # fallback: /next for recommendation channels
    rec_channels, rec_videos = await _get_rec_channels_via_next(session, video_id)
    all_channels.update(rec_channels)
    all_videos.update(rec_videos)

    return all_channels, all_videos


async def mine_comments_batch(video_ids, concurrency=5, max_pages_per_video=3):
    """Mine comments from multiple videos at once."""
    all_channels = set()
    all_videos = set()
    semaphore = asyncio.Semaphore(concurrency)

    async def _mine(session, vid):
        async with semaphore:
            ch, vi = await mine_comments(session, vid, max_pages=max_pages_per_video)
            all_channels.update(ch)
            all_videos.update(vi)

    connector = aiohttp.TCPConnector(limit=concurrency * 2, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        await asyncio.gather(*[_mine(session, vid) for vid in video_ids])

    return all_channels, all_videos


async def demo():
    print("=== Comment Mining Demo ===\n")

    seed_videos = {
        "dQw4w9WgXcQ": "Rick Astley",
        "jNQXAC9IVRw": "Me at the zoo",
        "kJQP7kiw5Fk": "Despacito",
        "9bZkp7q19f0": "Gangnam Style",
        "hTWKbfoikeg": "Smosh Pokemon",
    }

    connector = aiohttp.TCPConnector(limit=10, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        total_ch = set()
        total_vi = set()

        for vid, title in seed_videos.items():
            ch, vi = await mine_comments(session, vid, max_pages=3)
            new_ch = ch - total_ch
            total_ch.update(ch)
            total_vi.update(vi)
            print(f"  {title}: {len(ch)} channels ({len(new_ch)} new), {len(vi)} videos")

    print(f"\n  Total channels: {len(total_ch)}")
    print(f"  Total videos: {len(total_vi)}")

    avg = len(total_ch) / len(seed_videos)
    print(f"\n=== Scale ===")
    print(f"  {avg:.0f} channels/video avg")
    print(f"  With residential IP: actual commenter channels (50K+/video)")
    print(f"  Without: recommendation channels (~80/video, still useful)")
    print(f"  1M seeds -> ~{avg * 1e6 * 0.3:,.0f} channels (30% dedup)")


if __name__ == "__main__":
    asyncio.run(demo())
