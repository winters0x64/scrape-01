# WORKLOG — YouTube Video ID Enumeration POC

## Problem Statement

Enumerate as many YouTube video watch IDs as possible in 2-4 weeks, targeting 10-15B unique IDs with 32k CPUs and millions of proxies.

## Key Insight

YouTube video IDs are 64-bit integers encoded as 11-character URL-safe base64 strings. The 64-bit keyspace (2^64 = 18.4 quintillion) is far too sparse to brute-force — only ~15B of those slots contain real videos. The core insight is that the thumbnail CDN (`i.ytimg.com`) serves as an existence oracle: a HEAD request returns `Content-Length > 2KB` for real videos and exactly `1097` bytes for invalid IDs. This CDN endpoint is designed for massive throughput with minimal rate limiting, making it the ideal validator.

## Architecture

Two-phase pipeline: **Discovery** (find candidate IDs from structured sources) + **Validation** (confirm existence via thumbnail CDN).

### Discovery Methods (Direct Video ID Discovery)

| Method | How it Works | Estimated Yield |
|--------|-------------|-----------------|
| Common Crawl | Regex extract YouTube URLs from 300B+ web pages on AWS S3 | 2-5B IDs |
| UU Playlist | Convert 106M+ channel IDs (UC→UU) to enumerate all uploads | 5-10B IDs |
| Graph Crawl | BFS through YouTube recommendation graph via InnerTube `/next` | 2-5B IDs |
| Search Enum | Systematic InnerTube search queries (bigrams, dates, categories) | 500M-1B IDs |
| RD Mix Playlists | Auto-generated mixes (`RD` + videoId) surface alternative recs | 1-3B IDs |

### Long-Tail Methods (Channel Discovery → UU Expansion)

| Method | How it Works | Estimated Yield |
|--------|-------------|-----------------|
| Comment Mining | Extract commenter channel IDs from video comments | 10M+ channels |
| Channel Graph | BFS through featured channels / subscriptions | 50M+ channels |
| Handle Brute-Force | Enumerate short `/@xxx` handles (89% hit rate on 3-char) | 1-5M channels |
| TubeCensus | 106M channels from Internet Archive (pip-installable) | 106M channels |

### Validation

- HEAD request to `i.ytimg.com/vi/{ID}/hqdefault.jpg`
- Content-Length > 2KB = real video
- Content-Length = 1097 = placeholder (nonexistent)
- Measured: **319 req/s per machine**, projecting 10.2M/s @ 32k CPUs
- 10B IDs validated in ~0.3 hours at full scale

## Implementation Log

### Day 1 — Research & Architecture

- Researched YouTube video ID encoding (base64, 64-bit integers, constrained last character)
- Identified thumbnail CDN as the existence oracle (HEAD request, no auth, no rate limiting)
- Discovered InnerTube API (YouTube's internal API — no quota limits unlike Data API v3)
- Designed multi-source discovery architecture
- Identified TubeCensus dataset (106M+ channels from Internet Archive)

### Day 1 — Implementation

Built and verified 7 modules:

1. **config.py** — Shared constants: base64 alphabet, CDN URL template, InnerTube client config, SSL context
2. **video_id.py** — ID validation, int↔base64 conversion, random generation, text extraction
   - Verified round-trip encoding for known IDs (dQw4w9WgXcQ, jNQXAC9IVRw, kJQP7kiw5Fk)
3. **thumbnail_probe.py** — CDN existence check via HEAD requests
   - Verified: valid IDs return Content-Length 15-58KB, invalid return 1097 bytes
   - Benchmarked: 319 req/s from single machine
4. **innertube.py** — InnerTube API client (search, browse, next endpoints)
   - Recursive JSON walker extracts videoId from all renderer types
   - Continuation token extraction for infinite pagination
5. **uu_playlist.py** — Channel→uploads playlist enumeration (UC→UU prefix swap)
   - Verified: MrBeast=93 videos, T-Series=42 videos, YouTube=95 videos
6. **graph_crawl.py** — BFS through recommendation graph
   - Verified: 2 seeds → 258 unique IDs (129x expansion ratio)
7. **search_enum.py** — Systematic query generation and batch search
   - Verified: 547 unique IDs from 20 diverse queries
8. **common_crawl.py** — YouTube URL regex extraction from HTML/WARC data
   - 8 regex patterns covering all YouTube URL formats
9. **main.py** — End-to-end orchestrator running all modules
   - Full POC run: 463 unique video IDs discovered

### Day 1 — Long-Tail Research & Implementation

Researched the long-tail problem: random brute-force is infeasible (2^64 keyspace, 15B videos = 1 hit per 1.23B random IDs = 44 days per hit at 320 req/s). Studied:
- "Dialing for Videos" (McGrady et al., 2023) — exploits YouTube search case-insensitivity to test 1,024 IDs per query, but still a sampling technique not a harvesting one
- "Counting YouTube Videos via Random Prefix Sampling" (Zhou et al., IMC 2011) — 5-char prefix queries on YouTube search API
- TubeCensus (2026) — 106M+ channels from Internet Archive, pip-installable dataset
- oEmbed endpoint (`youtube.com/oembed`) — works as existence oracle but 47x slower than thumbnail CDN (6.7 vs 320 req/s)

**Key insight**: The long-tail strategy is channel discovery, not ID guessing. Every channel found = ~100 videos via UU playlist.

Built and verified 4 new long-tail modules:

7. **comment_mining.py** — Extract commenter `authorChannelId` from video comments via InnerTube `/next` continuation tokens
   - Verified: 241 unique channels from 5 seed videos (48 channels/video avg)
   - Recursive: discovered videos' comments yield more channels
8. **channel_expand.py** — BFS through channel graph (featured channels, homepage, about tab)
   - Verified: 3 seeds → 100 channels, 375 video IDs from homepages
   - Complements video-level BFS: 1 channel = ~100 videos vs ~15 from video recs
9. **handle_bruteforce.py** — Enumerate short YouTube handles (`/@xxx`) via InnerTube `/navigation/resolve_url`
   - Verified: **89% hit rate** on 3-char handles (180/200)
   - 3-char space = 35,594 handles, 4-char = 1.3M, 5-char = 48.7M — all brute-forceable
10. **mix_playlist.py** — Auto-generated RD Mix playlists (`RD` + videoId) via InnerTube
    - Verified: 75 unique videos from 5 seeds
    - Surfaces different recommendations than `/next` sidebar

Updated **main.py** orchestrator to run all 10 modules end-to-end:
- Full POC run: **1,083 unique video IDs** + **251 unique channels** discovered

### Issues Encountered & Fixed

- **Base64 alphabet order**: `string.ascii_letters` gives lowercase-first; YouTube uses uppercase-first. Fixed to `string.ascii_uppercase + string.ascii_lowercase + string.digits + "-_"`.
- **SSL certificate errors**: Anaconda Python missing root certs for Google's CDN. Fixed with `ssl.CERT_NONE` context for POC.
- **InnerTube returning 0 results**: Client version too old. Updated to `2.20260801.01.00` and added `Origin`/`Referer` headers.

## Scale-Up Plan

At full production scale (32k CPUs, millions of proxies):

1. **Coordinator**: Redis/Kafka queue for work distribution and dedup
2. **Bloom filter**: 18GB RAM for 15B IDs at 1% false positive rate
3. **Discovery workers**: Common Crawl (Spark on S3), UU Playlist (paginate 106M channels), Graph BFS, Search
4. **Validation workers**: Thumbnail HEAD requests through rotating proxy pool
5. **Proxy rotation**: IP rotation per-request to avoid any per-IP rate limiting
6. **Estimated timeline**: 2-4 weeks to 10-15B unique validated video IDs
