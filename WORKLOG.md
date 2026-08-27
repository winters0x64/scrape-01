# worklog -- youtube video ID enumeration POC

## what I'm doing

Enumerate as many youtube video watch IDs as possible. Target is 10-15B unique IDs in 2-4 weeks with 32k CPUs and a big proxy pool.

## the core trick

Video IDs are 64-bit integers encoded as 11-char base64. The keyspace is huge (2^64) but only ~15B slots have real videos. You can't brute-force that.

But youtube's thumbnail CDN (`i.ytimg.com`) acts as a free existence oracle -- HEAD `i.ytimg.com/vi/{ID}/hqdefault.jpg`, check Content-Length. Real videos return 15-58KB, dead IDs return exactly 1097 bytes. The CDN barely rate-limits, so you're compute/proxy bound.

## architecture

Discovery (find IDs) -> Validation (thumbnail CDN confirms they exist).

### discovery -- direct ID sources

| method | what it does | yield |
|--------|-------------|-------|
| Common Crawl | regex youtube URLs out of 300B+ archived web pages on S3 | 2-5B |
| UU Playlist | swap UC->UU in channel IDs to get uploads playlist, paginate | 5-10B |
| Graph Crawl | BFS through youtube recs via innertube /next | 2-5B |
| Search | systematic innertube search queries (bigrams, dates, etc) | 500M-1B |
| RD Mix | auto-gen mix playlists (RD + videoId), different recs than /next | 1-3B |
| Wayback CDX | query internet archive's CDX index for archived watch URLs | 500M-2B |

### discovery -- long-tail (find channels, then UU-enumerate them)

| method | what it does | yield |
|--------|-------------|-------|
| Comment Mining | pull commenter channel IDs from video comments | 10M+ channels |
| Channel Graph | BFS through featured channels / subs | 50M+ channels |
| Handle Brute-Force | enumerate /@xxx handles, 89% hit on 3-char | 1-5M channels |
| TubeCensus | 106M channels from internet archive, pip install | 106M channels |

### validation

- HEAD `i.ytimg.com/vi/{ID}/hqdefault.jpg`
- CLen > 2KB = real, CLen = 1097 = dead
- measured 200-320 req/s per machine (varies by network) -> 6-10M/s @ 32k CPUs
- 10B IDs validated in under an hour at full scale

## what I built

### research

- youtube IDs: base64-encoded 64-bit ints, last char constrained to 16 values
- thumbnail CDN oracle: no auth, no quota, way faster than oEmbed (320 vs 6.7 req/s)
- innertube API: youtube's internal API, no quota limits unlike Data API v3
- random brute-force: tested 5000 random IDs, 0 hits. math checks out -- 15B/2^64 = 1 hit per 1.23B random IDs. don't bother.
- oEmbed: works but 47x slower than thumbnail CDN. not worth it.
- "Dialing for Videos" (McGrady et al. 2023): uses search case-insensitivity to test 1024 IDs per query. clever for sampling, not great for harvesting.
- TubeCensus (2026): 106M channels from internet archive, pip-installable

### modules

1. **config.py** -- constants: base64 alphabet, CDN URL template, innertube client config, SSL ctx
2. **video_id.py** -- ID validation, int<->base64 conversion, random gen, text extraction
3. **thumbnail_probe.py** -- HEAD-based existence check. 200-320 req/s benchmarked (varies by network).
4. **innertube.py** -- innertube client for search/browse/next. recursive JSON walker for videoId extraction.
5. **uu_playlist.py** -- channel -> uploads playlist (UC->UU swap). MrBeast=93 vids, YouTube=94 vids in test.
6. **graph_crawl.py** -- video-level BFS through recs. 2 seeds -> 113-288 unique IDs (varies by YouTube's rec algorithm state).
7. **search_enum.py** -- query gen (chars, bigrams, dates, categories) + batch search. 521 IDs from 20 queries.
8. **common_crawl.py** -- queries Common Crawl's index API for youtube watch URLs, then fetches actual WARC records via byte-range for embedded video IDs. two modes: index-only (fast, IDs from URLs) and index+WARC (slower, ~3-5x yield from related videos in page HTML). 5 prefixes -> 210-503 IDs (varies by CC server responsiveness). no auth needed, public S3 bucket.
9. **comment_mining.py** -- two approaches: (a) fetch watch page HTML, extract ytInitialData, get comment continuation token, follow via /next to get actual commenter channels (needs residential IP); (b) fallback to /next with videoId for recommendation sidebar channels (~20-80/video). handles both old commentRenderer and new 2024+ commentEntityPayload formats. 3 seed videos -> 92 channels (rec fallback). youtube forces Restricted Mode on datacenter IPs, blocking comment tokens -- tested PREF/CONSENT/SOCS cookies, bpctr param, multiple innertube clients, even yt-dlp fails from the same IP.
10. **channel_expand.py** -- BFS through channel graph (featured, homepage, about tab). 3 seeds -> 100 channels + 455 video IDs.
11. **handle_bruteforce.py** -- enumerate /@xxx handles via innertube resolve_url. 89% hit rate on 3-char.
12. **mix_playlist.py** -- RD mix playlists, different recs than /next sidebar. 75 videos from 5 seeds.
13. **wayback_cdx.py** -- query internet archive's CDX index for archived youtube.com/watch URLs. 804M+ archived URLs, 2-char prefix queries with collapse=urlkey. 10 prefixes -> 4,698 IDs, zero overlap with other methods.
14. **main.py** -- runs all 11 modules, prints summary table. full POC: ~5,000 video IDs + ~230 channels (varies between runs). every module hits live services, nothing simulated.

### bugs I hit

- base64 alphabet was lowercase-first but youtube uses uppercase-first. subtle.
- SSL cert errors with anaconda python (missing google root certs). used CERT_NONE for POC. hit the same thing with commoncrawl.org and web.archive.org.
- innertube returning 0 results because client version was stale. updated to 2.20260826.01.00 and added Origin/Referer headers.
- common crawl index API: duplicate `filter` keys in a python dict silently drops one. had to use a list of tuples instead.
- common crawl CDX: initial queries returned bare `watch?` URLs without video IDs. needed specific `v=XX*` prefixes + status:200 filter to get the real watch pages.
- comment mining restricted mode: youtube forces restricted mode server-side on datacenter/flagged IPs. comment continuation token replaced with messageRenderer saying "Restricted Mode has hidden comments for this video." tried every cookie combo (PREF f2=0, CONSENT, SOCS), bpctr param, has_verified, multiple innertube clients (WEB, MWEB, ANDROID, IOS). yt-dlp also fails from the same IP. not cookie-based -- it's IP detection. fix: residential proxies.
- comment data format change (2024): comments moved from `commentRenderer` in `onResponseReceivedEndpoints` to `frameworkUpdates.entityBatchUpdate.mutations[].payload.commentEntityPayload`. author channel ID now at `.author.channelId` instead of `.authorEndpoint.browseEndpoint.browseId`.

## scale-up plan

with 32k CPUs and proxy rotation:

1. coordinator: redis or kafka for work distribution + dedup
2. bloom filter: 18GB RAM for 15B IDs at 1% FP rate
3. discovery workers: common crawl on spark/EMR, UU playlist pagination across 106M channels, graph BFS, search enum
4. validation workers: thumbnail HEAD through rotating proxies
5. proxy rotation: per-request IP rotation to avoid per-IP limiting
6. timeline: 2-4 weeks to 10-15B unique validated video IDs
