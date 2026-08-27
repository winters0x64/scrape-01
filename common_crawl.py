# common_crawl.py -- extract youtube video IDs from Common Crawl
#
# Common Crawl has 300B+ archived web pages on S3. Tons of them link to
# youtube. Two extraction modes:
#
# 1. Index-only: query the CC index API for youtube.com/watch URLs,
#    pull video IDs straight from the URL field. Fast, no WARC download.
#
# 2. WARC fetch: download the actual HTML via byte-range requests to
#    data.commoncrawl.org, regex out all embedded video IDs (related
#    videos, embeds, etc). Slower but way higher yield per record.
#
# No auth needed -- the index API and S3 bucket are both public.

import re
import json
import gzip
import asyncio
import aiohttp
from video_id import is_valid_video_id
from config import SSL_CONTEXT

CC_INDEX_BASE = "https://index.commoncrawl.org"
CC_DATA_BASE = "https://data.commoncrawl.org"

# latest available crawl -- bump this as new ones come out
CC_INDEX = "CC-MAIN-2025-08"

YOUTUBE_URL_PATTERNS = [
    re.compile(r'youtube\.com/watch\?[^\s"\'<>]*v=([A-Za-z0-9_-]{11})'),
    re.compile(r'youtu\.be/([A-Za-z0-9_-]{11})'),
    re.compile(r'youtube\.com/embed/([A-Za-z0-9_-]{11})'),
    re.compile(r'youtube\.com/v/([A-Za-z0-9_-]{11})'),
    re.compile(r'youtube\.com/shorts/([A-Za-z0-9_-]{11})'),
    re.compile(r'youtube-nocookie\.com/embed/([A-Za-z0-9_-]{11})'),
    re.compile(r'i\.ytimg\.com/vi/([A-Za-z0-9_-]{11})'),
    re.compile(r'img\.youtube\.com/vi/([A-Za-z0-9_-]{11})'),
]

VIDEO_ID_FROM_URL = re.compile(r'[?&]v=([A-Za-z0-9_-]{11})')


def extract_youtube_ids_from_html(html):
    """Regex all youtube video IDs out of an HTML string."""
    ids = set()
    for pattern in YOUTUBE_URL_PATTERNS:
        for match in pattern.finditer(html):
            vid = match.group(1)
            if is_valid_video_id(vid):
                ids.add(vid)
    return ids


def process_warc_chunk(data):
    """Extract IDs from a raw WARC data chunk."""
    try:
        text = data.decode("utf-8", errors="ignore")
    except Exception:
        return set()
    return extract_youtube_ids_from_html(text)


async def query_cc_index(session, url_prefix, limit=100, crawl=CC_INDEX):
    """Query Common Crawl's index API for URLs matching a prefix.
    Returns list of index records (dicts with url, filename, offset, length)."""
    index_url = f"{CC_INDEX_BASE}/{crawl}-index"
    params = [
        ("url", url_prefix),
        ("output", "json"),
        ("limit", str(limit)),
        ("filter", "mime:text/html"),
        ("filter", "status:200"),
    ]
    try:
        async with session.get(index_url, params=params,
                               timeout=aiohttp.ClientTimeout(total=30),
                               ssl=SSL_CONTEXT) as resp:
            if resp.status != 200:
                return []
            text = await resp.text()
            records = []
            for line in text.strip().splitlines():
                try:
                    records.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
            return records
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return []


def extract_ids_from_index_records(records):
    """Pull video IDs from the URL field of index records (no WARC download)."""
    ids = set()
    for rec in records:
        url = rec.get("url", "")
        for match in VIDEO_ID_FROM_URL.finditer(url):
            vid = match.group(1)
            if is_valid_video_id(vid):
                ids.add(vid)
    return ids


async def fetch_warc_record(session, filename, offset, length):
    """Fetch a single WARC record via byte-range from data.commoncrawl.org."""
    url = f"{CC_DATA_BASE}/{filename}"
    end = int(offset) + int(length) - 1
    headers = {"Range": f"bytes={offset}-{end}"}
    try:
        async with session.get(url, headers=headers,
                               timeout=aiohttp.ClientTimeout(total=30),
                               ssl=SSL_CONTEXT) as resp:
            if resp.status not in (200, 206):
                return ""
            data = await resp.read()
            try:
                text = gzip.decompress(data).decode("utf-8", errors="ignore")
            except (gzip.BadGzipFile, OSError):
                text = data.decode("utf-8", errors="ignore")
            return text
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return ""


async def harvest_from_index(prefixes, limit_per_prefix=50, concurrency=3, fetch_warc=False):
    """Query the CC index for youtube watch URLs and extract video IDs.

    If fetch_warc=True, also downloads the WARC records to get related video IDs
    from the page HTML (much higher yield but slower).
    """
    all_ids = set()
    semaphore = asyncio.Semaphore(concurrency)

    async def _process_prefix(session, prefix):
        async with semaphore:
            records = await query_cc_index(session, prefix, limit=limit_per_prefix)
            if not records:
                return prefix, set()

            # always get IDs from the index URLs themselves
            ids = extract_ids_from_index_records(records)

            # optionally fetch WARC records for embedded IDs
            if fetch_warc:
                for rec in records[:5]:  # limit WARC fetches per prefix
                    fn = rec.get("filename", "")
                    off = rec.get("offset", "")
                    ln = rec.get("length", "")
                    if fn and off and ln:
                        html = await fetch_warc_record(session, fn, off, ln)
                        if html:
                            ids.update(extract_youtube_ids_from_html(html))

            return prefix, ids

    connector = aiohttp.TCPConnector(limit=concurrency * 2, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [_process_prefix(session, p) for p in prefixes]
        results = await asyncio.gather(*tasks)

        for prefix, ids in results:
            new = ids - all_ids
            all_ids.update(ids)
            if ids:
                print(f"    {prefix}: {len(ids)} IDs ({len(new)} new)")

    return all_ids


async def demo():
    print("=== Common Crawl Extraction Demo ===\n")

    # query the CC index for youtube watch pages with specific ID prefixes
    prefixes = [
        "youtube.com/watch?v=dQ*",
        "youtube.com/watch?v=jN*",
        "youtube.com/watch?v=kJ*",
        "youtube.com/watch?v=9b*",
        "youtube.com/watch?v=hT*",
    ]

    print(f"  Mode 1: Index-only (fast, IDs from URLs)\n")
    index_ids = await harvest_from_index(prefixes, limit_per_prefix=50, concurrency=3, fetch_warc=False)
    print(f"\n  Index-only: {len(index_ids)} unique IDs")
    if index_ids:
        print(f"  Sample: {list(index_ids)[:8]}")

    print(f"\n  Mode 2: Index + WARC fetch (slower, higher yield)\n")
    warc_ids = await harvest_from_index(prefixes[:3], limit_per_prefix=20, concurrency=2, fetch_warc=True)
    extra = warc_ids - index_ids
    print(f"\n  With WARC: {len(warc_ids)} unique IDs ({len(extra)} extra from page HTML)")
    if extra:
        print(f"  Extra sample: {list(extra)[:8]}")

    total = index_ids | warc_ids
    print(f"\n  Total: {len(total)} unique IDs from {len(prefixes)} prefixes")

    print(f"\n=== Scale ===")
    avg = len(index_ids) / len(prefixes) if prefixes else 0
    print(f"  {avg:.0f} IDs/prefix (index-only)")
    print(f"  youtube.com/watch has millions of indexed pages per crawl")
    print(f"  WARC fetch multiplies yield ~5-10x (related videos in HTML)")
    print(f"  ~2.5B pages/crawl, ~5-10% have youtube links")
    print(f"  Estimated: 2-5B unique IDs across 12 monthly crawls")


if __name__ == "__main__":
    asyncio.run(demo())
