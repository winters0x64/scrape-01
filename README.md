# YouTube Video ID Enumeration

Enumerate as many YouTube video watch IDs as possible. Target: 10-15B unique IDs in 2-4 weeks with 32k CPUs and proxy rotation.

## The Problem

YouTube has ~15 billion public videos. Each has an 11-character ID like `dQw4w9WgXcQ`. I need to find all of them (or as close to all as I can get).

### Why You Can't Just Guess

Video IDs are 64-bit integers encoded in base64. The alphabet is `A-Za-z0-9-_` (64 chars), 11 positions, last char constrained to 16 values. Total keyspace: 2^64 = 18.4 quintillion possible IDs. Only ~15B are real videos.

That means a random guess has a 1-in-1.23-billion chance of hitting a real video. At 320 req/s, that's 44 days to find a single video. I tested this -- 5,000 random IDs, zero hits.

So brute-forcing the ID space is out. I need structured discovery.

## Architecture

Two phases:

```
DISCOVERY (find candidate IDs)  -->  VALIDATION (confirm they exist)
```

Discovery uses 9 methods that pull IDs from different sources -- all of them hit live services in this POC, nothing is simulated. Validation uses YouTube's thumbnail CDN as a fast existence oracle.

## Validation: Thumbnail CDN Oracle

Every video has a thumbnail at `i.ytimg.com/vi/{ID}/hqdefault.jpg`. A HEAD request returns:

- **Real video:** Content-Length = 15,000 - 58,000 bytes
- **Dead ID:** Content-Length = exactly 1,097 bytes (gray placeholder)

No auth, no API key, no quota. The CDN is built for billions of users, so it barely rate-limits.

Benchmarked at **200-320 req/s** per machine (varies by network conditions). At 32k CPUs = **6-10M checks/sec**. 10B IDs validated in under an hour.

I also tested oEmbed (`youtube.com/oembed`) -- it works but only manages 6.7 req/s. 47x slower. Not worth it.

## Discovery Methods

### 1. Common Crawl (est. 2-5B IDs)

Common Crawl is a nonprofit that archives the entire web monthly. ~300B pages per crawl, stored as raw HTML on Amazon S3.

Billions of web pages link to YouTube -- blogs, forums, news, social media. I regex-scan the HTML for all YouTube URL formats:

```
youtube.com/watch?v=XXXXXXXXXXX
youtu.be/XXXXXXXXXXX
youtube.com/embed/XXXXXXXXXXX
youtube.com/shorts/XXXXXXXXXXX
youtube.com/v/XXXXXXXXXXX
youtube-nocookie.com/embed/XXXXXXXXXXX
i.ytimg.com/vi/XXXXXXXXXXX/...
img.youtube.com/vi/XXXXXXXXXXX/...
```

8 regex patterns cover every format. Each monthly crawl yields ~500M-1B YouTube URLs. Across 12 crawls (a year of data), after dedup: 2-5B unique video IDs.

Zero interaction with YouTube. Just parsing text files on S3. Embarrassingly parallel -- 32k CPUs on Spark/EMR can process a full crawl in 2-4 hours.

The POC has two modes:
1. **Index-only:** query Common Crawl's CDX index API (`index.commoncrawl.org`) for `youtube.com/watch?v=*` URLs and extract video IDs directly from the URL field. Fast, no WARC download.
2. **Index + WARC fetch:** also download the actual archived HTML via byte-range requests to `data.commoncrawl.org` and regex out all embedded video IDs (related videos, sidebar recommendations, embeds). Slower but ~3-5x higher yield per record since each YouTube watch page has 10-20 related video IDs in the HTML.

No auth, no API key -- the index and S3 bucket are both public.

**Module:** `common_crawl.py`
**POC:** 210-503 IDs from 5 prefixes (varies by CC server responsiveness; real index queries + WARC byte-range fetches)

### 2. UU Playlist Enumeration (est. 5-10B IDs)

Every YouTube channel has a hidden "uploads" playlist. The playlist ID is the channel ID with `UC` swapped to `UU`.

```
Channel:  UCX6OQ3DkcsbYNE6H8uQQuVA  (MrBeast)
Playlist: UUX6OQ3DkcsbYNE6H8uQQuVA  (all MrBeast uploads)
```

Paginate through the playlist via InnerTube `/browse` -- each page returns ~100 video IDs with a continuation token.

This is the single highest-yield method. TubeCensus (an Internet Archive dataset, pip-installable) has 106M channel IDs. 106M channels x ~100 videos each = ~10.6B video IDs. If you have all the channels, you have all the videos.

**Module:** `uu_playlist.py`
**POC:** MrBeast = 93 videos, YouTube channel = 94 videos (2 pages each)

### 3. Search Enumeration (est. 500M-1B IDs)

YouTube's internal API (InnerTube) has a `/search` endpoint -- same thing the website uses. Unlike the official Data API v3 (10,000 units/day quota), InnerTube has no hard quota.

Generate queries systematically:
- Single chars: `a` through `z`, `0` through `9`
- Bigrams: `aa`, `ab`, ... `zz` (1,296 queries)
- Date strings: `2024-01-01`, `2024-01-02`, ...
- Category combos: `music 2024`, `gaming tutorial`, etc.

Each query returns 20-40 videos per page with continuation tokens for more. Apply filters (upload date, duration, type) to get different result sets from the same query.

**Module:** `search_enum.py`
**POC:** 5 queries -> 134 unique IDs

### 4. Recommendation Graph Crawl (est. 2-5B IDs)

InnerTube `/next` returns 10-20 "Up Next" recommendations for any video. BFS through this graph:

```
Seed video
  -> 15 recommendations
    -> 15 x 15 = 225
      -> 225 x 15 = 3,375
        -> exponential until you hit dupes
```

Start with seed videos, get their recs, get recs of recs, keep a seen-set to avoid cycles.

**Module:** `graph_crawl.py`
**POC:** 2 seeds -> 113-288 unique IDs in ~2 seconds

### 5. RD Mix Playlists (est. 1-3B IDs)

YouTube auto-generates a "Mix" playlist for every video. Playlist ID = `RD` + video ID.

```
Video:    dQw4w9WgXcQ
Mix:      RDdQw4w9WgXcQ  (25-50 auto-curated videos)
```

These use a different algorithm than the `/next` sidebar -- heavily influenced by audio fingerprinting, so they surface covers, remixes, and obscure uploads the normal recs miss. Browse via InnerTube `/next` with the playlist ID.

**Module:** `mix_playlist.py`
**POC:** 2 seeds -> 75 unique videos (many not found by graph crawl; not all videos have mixes available via InnerTube)

### 6. Wayback Machine CDX (est. 500M-2B IDs)

The Internet Archive's Wayback Machine has archived 804M+ YouTube watch page URLs. Their CDX API lets you query this index.

Query `web.archive.org/cdx/search/cdx` with 2-character video ID prefixes and `collapse=urlkey` for dedup. 64^2 = 4,096 prefixes covers the full ID space. Each prefix returns hundreds of unique archived URLs I regex video IDs from.

Completely separate archive from Common Crawl -- different crawls, different URLs. In my POC, Wayback found 3,765 IDs with zero overlap with all other methods.

No auth, free, no YouTube interaction.

**Module:** `wayback_cdx.py`
**POC:** 8 prefixes -> 3,765 unique IDs (zero overlap with other methods)

### 7. Comment Mining (est. 10M+ channels)

Every YouTube commenter has a channel. Popular videos have 50K-100K+ comments from unique creators -- many of them small channels with 10-100 videos that never show up in search or recommendations.

Two-step approach:
1. Fetch the watch page HTML, extract `ytInitialData`, find the comment continuation token at `contents.twoColumnWatchNextResults.results.results.contents` -> `itemSectionRenderer` (sectionIdentifier: `comment-item-section`) -> `continuationItemRenderer.continuationEndpoint.continuationCommand.token`
2. Follow the continuation token via InnerTube `/next` to paginate through comments

Comment data format changed in 2024:
- **Old:** `commentRenderer` -> `authorEndpoint.browseEndpoint.browseId`
- **New:** `frameworkUpdates.entityBatchUpdate.mutations[].payload.commentEntityPayload.author.channelId`

**IP restriction:** YouTube forces Restricted Mode on datacenter/flagged IPs, replacing the comment continuation token with a `messageRenderer` that says "Restricted Mode has hidden comments for this video." Cookie-based bypasses (PREF, CONSENT, SOCS) don't work -- it's server-side IP detection. Even yt-dlp gets blocked from datacenter IPs. Requires residential IP or proper proxy rotation.

Fallback: when Restricted Mode blocks comments, the module calls `/next` with just the `videoId` to extract channel IDs from the recommendation sidebar (~20-80 channels per video). Not actual commenters, but still useful for discovery.

**Module:** `comment_mining.py`
**POC:** 5 seed videos -> 104 unique channels (recommendation fallback, no residential IP available)

### 8. Channel Graph Expansion (est. 50M+ channels)

Channels link to other channels via:
- **Channels tab** -- manually curated featured channels
- **Homepage** -- collaborator mentions, featured content
- **About tab** -- related channel links

BFS through this graph, hitting all three tabs per channel in parallel via InnerTube `/browse`. Finds clusters -- niche communities (ham radio, model trains, regional language creators) where one known channel leads to dozens of unknown ones.

**Module:** `channel_expand.py`
**POC:** 5 seed channels -> 50 channels + 603 video IDs from homepages

### 9. Handle Brute-Force (est. 1-5M channels)

YouTube handles (`/@xxx`) are 3-30 chars, start with a letter, case-insensitive. Short handles are a tiny space:

| Length | Possible | Brute-forceable? |
|--------|----------|-----------------|
| 3-char | 35,594 | trivially |
| 4-char | 1.3M | easily |
| 5-char | 48.7M | doable |

Resolve each via InnerTube `/navigation/resolve_url` -- send the handle URL, get back the UC... channel ID.

**89% hit rate on 3-character handles.** Most short handles are taken.

**Module:** `handle_bruteforce.py`
**POC:** 100 3-char handles -> 89 real channels

## The Long-Tail Strategy

The long-tail problem: most videos are on small channels that don't appear in search, recommendations, or web archives. The solution is to find *channels*, then enumerate their videos:

```
Comment Mining    --\
Channel Graph     ---+--> Channel IDs --> UU Playlists --> Video IDs
Handle Brute-Force--/
TubeCensus --------/
```

Every channel found = ~100 videos. The problem reduces to: find as many channels as possible.

## InnerTube API

Most modules talk to YouTube through InnerTube (`youtubei/v1/`). Three endpoints:

| Endpoint | Used For |
|----------|----------|
| `/search` | search queries |
| `/browse` | channels, playlists, trending |
| `/next` | recommendations, comments, mix playlists |

Requires a `context` object with client name/version (`2.20260826.01.00`) and `Origin`/`Referer` headers. No API key needed. Responses are deeply nested JSON -- I use a recursive walker that finds `videoId` and `browseId` fields regardless of renderer type.

**Module:** `innertube.py` (shared by 7 other modules)

## Scale-Up Plan

```
+----------------------------------+
|    Coordinator (Redis/Kafka)     |
|   dedup queue + work distrib.    |
+--------+-----------+------------+
         |           |
   +-----v-----+ +--v---------+
   | Discovery  | | Validation |
   |  Workers   | |  Workers   |
   |            | |            |
   | CommonCrawl| | HEAD ->    |
   | Wayback CDX| |   CDN      |
   | UU Playlist| | check CLen |
   | InnerTube  | |            |
   | Graph BFS  | |            |
   | Comments   | |            |
   | Ch. Graph  | |            |
   | Handles    | |            |
   +-----+------+ +---+--------+
         |            |
   +-----v------------v--------+
   |     Bloom Filter (dedup)  |
   |     18GB for 15B IDs      |
   |     1% false positive     |
   +---------------------------+
```

- **Bloom filter:** 15B IDs in a hash set would be ~300GB+ RAM. A bloom filter at 1% FP rate: 15B x 1.2 bytes = 18GB. Fits on one machine.
- **Proxy rotation:** per-request IP rotation to avoid per-IP throttling on the CDN and InnerTube
- **Timeline:** 2-4 weeks to 10-15B unique validated video IDs

## POC Results

Full run on a single laptop, all 11 modules:

```
Method                      | POC        | At Scale (2-4 wks)
----------------------------+------------+--------------------
Common Crawl                |    210-503 | 2-5B
UU Playlist                 |        187 | 5-10B
Search                      |        134 | 500M-1B
Graph Crawl                 |        113 | 2-5B
Comment Mining (channels)   |        104 | 10M+ ch
Channel Expansion           |         50 | 50M+ ch
Handle Brute-Force          |         89 | 1-5M ch
RD Mix Playlists            |         75 | 1-3B
Wayback CDX                 |      3,765 | 500M-2B
----------------------------+------------+--------------------
Thumbnail validation        |    263/s   | 8.4M/s @ 32k CPUs
----------------------------+------------+--------------------
Total (deduped)             |     ~5,000 | 10-15B
```

## Running It

```bash
pip install aiohttp aiofiles
python main.py
```

Runs all 11 modules sequentially, prints results, saves to `discovered_ids.json`.

Individual module demos:
```bash
python thumbnail_probe.py
python uu_playlist.py
python graph_crawl.py
python search_enum.py
python common_crawl.py
python comment_mining.py
python channel_expand.py
python handle_bruteforce.py
python mix_playlist.py
python wayback_cdx.py
```

## Files

| File | What it does |
|------|-------------|
| `config.py` | shared constants: base64 alphabet, CDN URL, InnerTube config, SSL |
| `video_id.py` | ID validation, int<->base64, random gen, text extraction |
| `thumbnail_probe.py` | HEAD-based existence check via thumbnail CDN |
| `innertube.py` | InnerTube API client (search, browse, next) |
| `uu_playlist.py` | channel -> uploads playlist enumeration |
| `graph_crawl.py` | BFS through recommendation graph |
| `search_enum.py` | systematic search query generation + execution |
| `common_crawl.py` | regex extraction from HTML/WARC data |
| `comment_mining.py` | extract commenter channel IDs |
| `channel_expand.py` | BFS through channel graph |
| `handle_bruteforce.py` | enumerate short /@handles |
| `mix_playlist.py` | auto-generated RD mix playlists |
| `wayback_cdx.py` | Wayback Machine CDX index extraction |
| `main.py` | orchestrator -- runs everything, prints summary |
| `WORKLOG.md` | research log and implementation notes |

## Bugs Hit During Development

- **Base64 alphabet order:** `string.ascii_letters` gives lowercase-first, but YouTube uses uppercase-first. Caused round-trip encoding failures on known IDs. Fixed the alphabet to `A-Za-z0-9-_`.
- **SSL cert errors:** Anaconda Python missing root certs for Google's CDN. Used `ssl.CERT_NONE` for POC (not for production). Same issue hit with `commoncrawl.org` and `web.archive.org`.
- **InnerTube returning 0 results:** Client version was stale. Updated to `2.20260826.01.00` and added `Origin`/`Referer` headers.
- **Common Crawl duplicate filter keys:** Python dicts can't have duplicate keys, so `{"filter": "mime:text/html", "filter": "status:200"}` silently drops one. Fixed by using a list of tuples for query params.
- **Common Crawl CDX returning bare URLs:** Initial prefix query on `youtube.com/watch` returned URLs without video IDs (just `/watch?`). Fixed by querying with specific `v=XX*` prefixes and filtering to `status:200` HTML responses.
- **Comment mining Restricted Mode:** YouTube forces Restricted Mode server-side for datacenter/flagged IPs, hiding comments regardless of cookies (PREF, CONSENT, SOCS all tried). Even yt-dlp gets blocked from the same IP. Comment data format also changed in 2024 -- moved from `commentRenderer` to `frameworkUpdates.entityBatchUpdate.mutations[].payload.commentEntityPayload`. Code handles both formats, falls back to recommendation channel extraction when comments are blocked.
