"""
YouTube Video ID Enumeration — Proof of Concept

Architecture Overview:
━━━━━━━━━━━━━━━━━━━━━

The system has two phases: DISCOVERY and VALIDATION.

DISCOVERY produces candidate video IDs from multiple sources:
  1. Common Crawl — regex extraction from the web's largest open archive (2-5B IDs)
  2. UU Playlist  — enumerate every video from 106M+ known channels (5-10B IDs)
  3. Graph Crawl  — BFS through YouTube's recommendation graph (2-5B IDs)
  4. Search Enum  — systematic queries via InnerTube search (500M-1B IDs)

VALIDATION confirms existence via the thumbnail CDN:
  - HEAD request to i.ytimg.com/vi/{ID}/hqdefault.jpg
  - Content-Length > 2KB = real video, < 2KB = placeholder (nonexistent)
  - CDN endpoint = minimal rate limiting → compute/proxy-bound at scale

The pipeline at full scale (32k CPUs, millions of proxies):
  ┌─────────────────────────────────────────────┐
  │           Coordinator / Queue               │
  │   (Redis/Kafka — dedup + work distribution) │
  └──────────┬──────────────┬───────────────────┘
             │              │
      ┌──────▼──────┐ ┌────▼───────┐
      │  Discovery  │ │  Validator │
      │   Workers   │ │   Workers  │
      │ CommonCrawl │ │ HEAD→CDN   │
      │ UU Playlist │ │ Check CLen │
      │ InnerTube   │ │            │
      │ Graph BFS   │ │            │
      └──────┬──────┘ └─────┬──────┘
             │              │
      ┌──────▼──────────────▼──────┐
      │   Dedup Store              │
      │   Bloom filter: 15B IDs   │
      │   ≈ 18GB RAM @ 1% FP      │
      └────────────────────────────┘

Target: 10-15B unique video IDs in 2-4 weeks.

Long-tail strategy:
  The video ID keyspace (2^64) is too sparse for random brute-force
  (1 hit per 1.23B random IDs). Instead, we maximize channel discovery
  through 4 additional methods, then convert channels → videos via UU playlists:

  7. Comment Mining   — extract commenter authorChannelIds from video comments
  8. Channel Expansion — BFS through featured channels / subscriptions graph
  9. Handle Brute-Force — enumerate short YouTube handles (/@xxx) → channel IDs
  10. RD Mix Playlists — auto-generated mixes surface different recs than /next
"""

import asyncio
import time
import json


async def run_all_demos():
    """Run each enumeration method's demo to verify it works."""

    print("=" * 70)
    print("  YOUTUBE VIDEO ID ENUMERATION — PROOF OF CONCEPT")
    print("=" * 70)
    print()

    all_discovered = set()
    all_channels = set()

    # ── 1. Video ID utilities ──
    print("━" * 70)
    print("  MODULE 1: Video ID Utilities")
    print("━" * 70)
    print()
    from video_id import (
        is_valid_video_id,
        video_id_to_int,
        int_to_video_id,
        generate_random_video_id,
        extract_video_ids_from_text,
    )

    test_ids = ["dQw4w9WgXcQ", "jNQXAC9IVRw", "kJQP7kiw5Fk"]
    print("  Validation & round-trip encoding:")
    for vid in test_ids:
        n = video_id_to_int(vid)
        rt = int_to_video_id(n)
        print(f"    {vid} → int={n} → {rt} (match={vid == rt})")

    print(f"\n  Random ID generation (5 samples):")
    for _ in range(5):
        rid = generate_random_video_id()
        print(f"    {rid} (valid={is_valid_video_id(rid)})")

    sample_text = "Watch https://youtube.com/watch?v=dQw4w9WgXcQ and https://youtu.be/jNQXAC9IVRw"
    extracted = extract_video_ids_from_text(sample_text)
    print(f"\n  Text extraction: {extracted}")

    # ── 2. Common Crawl extraction ──
    print()
    print("━" * 70)
    print("  MODULE 2: Common Crawl Extraction")
    print("━" * 70)
    print()
    from common_crawl import simulate_common_crawl_extraction

    cc_result = simulate_common_crawl_extraction()
    print(f"  Processed {len(cc_result['per_page'])} sample HTML pages")
    print(f"  Total unique IDs extracted: {cc_result['total_unique_ids']}")
    print(f"  IDs: {cc_result['all_ids']}")
    all_discovered.update(cc_result['all_ids'])

    # ── 3. Thumbnail CDN probe ──
    print()
    print("━" * 70)
    print("  MODULE 3: Thumbnail CDN Probe (Core Insight)")
    print("━" * 70)
    print()
    from thumbnail_probe import probe_batch, benchmark_throughput

    known_valid = ["dQw4w9WgXcQ", "jNQXAC9IVRw", "kJQP7kiw5Fk", "9bZkp7q19f0"]
    random_invalid = [generate_random_video_id() for _ in range(15)]
    probe_ids = known_valid + random_invalid

    print(f"  Probing {len(known_valid)} known valid + {len(random_invalid)} random IDs...\n")
    results = await probe_batch(probe_ids, concurrency=10)

    for vid, exists, cl in results:
        marker = "✓" if exists else "✗"
        source = "known" if vid in known_valid else "random"
        print(f"    {marker} {vid}  CLen={cl:>8}  ({source})")

    valid = [v for v, e, _ in results if e]
    invalid = [v for v, e, _ in results if not e]
    print(f"\n  Valid: {len(valid)} | Invalid: {len(invalid)}")

    # Benchmark
    print(f"\n  Running throughput benchmark (200 requests)...")
    bench_ids = known_valid * 10 + [generate_random_video_id() for _ in range(160)]
    stats = await benchmark_throughput(bench_ids, concurrency=30)
    print(f"    Requests/sec: {stats['requests_per_second']}")
    print(f"    Total checked: {stats['total_checked']} in {stats['elapsed_seconds']}s")

    rps = stats['requests_per_second']
    print(f"\n  Scale projection:")
    print(f"    1 machine:     {rps:.0f} req/s")
    print(f"    32k CPUs:      {rps * 32000:,.0f} req/s ({rps * 32000 / 1e6:.1f}M/s)")
    print(f"    10B IDs check: {10e9 / (rps * 32000) / 3600:.1f} hours")

    # ── 4. UU Playlist enumeration ──
    print()
    print("━" * 70)
    print("  MODULE 4: UU Playlist Enumeration")
    print("━" * 70)
    print()
    from uu_playlist import channel_id_to_uploads_playlist, enumerate_channel_videos

    import aiohttp
    from config import SSL_CONTEXT
    uu_video_count = 0
    test_channels = [
        ("UCX6OQ3DkcsbYNE6H8uQQuVA", "MrBeast"),
        ("UCBR8-60-B28hp2BmDPdntcQ", "YouTube"),
    ]

    connector = aiohttp.TCPConnector(limit=10, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        for channel_id, name in test_channels:
            playlist_id = channel_id_to_uploads_playlist(channel_id)
            print(f"  Channel: {name}")
            print(f"    {channel_id} → {playlist_id}")

            videos = await enumerate_channel_videos(session, channel_id, max_pages=2)
            uu_video_count += len(videos)
            print(f"    Videos found (2 pages): {len(videos)}")
            if videos:
                print(f"    Sample: {videos[:5]}")
                all_discovered.update(videos)
            print()

    # ── 5. Search enumeration ──
    print("━" * 70)
    print("  MODULE 5: Search Enumeration")
    print("━" * 70)
    print()
    from search_enum import systematic_search, generate_single_char_queries

    queries = generate_single_char_queries()[:5]  # Just 5 for demo
    print(f"  Running {len(queries)} search queries: {queries}\n")

    search_ids, search_stats = await systematic_search(queries, concurrency=2, max_pages_per_query=1)
    print(f"  Unique IDs from search: {len(search_ids)}")
    if search_ids:
        print(f"  Sample: {list(search_ids)[:5]}")
    all_discovered.update(search_ids)

    # ── 6. Graph crawl ──
    print()
    print("━" * 70)
    print("  MODULE 6: Recommendation Graph Crawl")
    print("━" * 70)
    print()
    from graph_crawl import bfs_crawl

    seeds = ["dQw4w9WgXcQ", "jNQXAC9IVRw"]
    print(f"  BFS from {len(seeds)} seeds, target 100 videos\n")

    graph_ids = await bfs_crawl(seeds, max_videos=100, concurrency=3)
    print(f"\n  Discovered: {len(graph_ids)} unique IDs")
    all_discovered.update(graph_ids)

    # ── 7. Comment Mining (Long-tail) ──
    print()
    print("━" * 70)
    print("  MODULE 7: Comment Mining (Long-Tail Channel Discovery)")
    print("━" * 70)
    print()
    from comment_mining import mine_comments

    comment_seeds = ["dQw4w9WgXcQ", "jNQXAC9IVRw", "9bZkp7q19f0"]
    connector = aiohttp.TCPConnector(limit=10, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        comment_channels = set()
        comment_videos = set()
        for vid in comment_seeds:
            ch, vi = await mine_comments(session, vid, max_pages=2)
            new_ch = ch - comment_channels
            comment_channels.update(ch)
            comment_videos.update(vi)
            print(f"  {vid}: {len(ch)} channels ({len(new_ch)} new), {len(vi)} videos")

    all_discovered.update(comment_videos)
    all_channels.update(comment_channels)
    print(f"\n  Total channels from comments: {len(comment_channels)}")
    print(f"  Total videos from comments: {len(comment_videos)}")

    # ── 8. Channel Graph Expansion (Long-tail) ──
    print()
    print("━" * 70)
    print("  MODULE 8: Channel Graph Expansion (Long-Tail)")
    print("━" * 70)
    print()
    from channel_expand import bfs_channel_crawl

    expand_seeds = list(comment_channels)[:5] if comment_channels else ["UCX6OQ3DkcsbYNE6H8uQQuVA"]
    print(f"  BFS from {len(expand_seeds)} channels (sourced from comment mining)\n")

    expanded_channels, expanded_videos = await bfs_channel_crawl(
        expand_seeds, max_channels=50, concurrency=3
    )
    all_channels.update(expanded_channels)
    all_discovered.update(expanded_videos)
    print(f"\n  Channels discovered: {len(expanded_channels)}")
    print(f"  Videos from homepages: {len(expanded_videos)}")

    # ── 9. Handle Brute-Force (Long-tail) ──
    print()
    print("━" * 70)
    print("  MODULE 9: Handle Brute-Force (Long-Tail Channel Discovery)")
    print("━" * 70)
    print()
    from handle_bruteforce import bruteforce_handles, generate_handles

    sample_handles = generate_handles(3)[:100]  # First 100 of 35K
    print(f"  Brute-forcing {len(sample_handles)} 3-char handles...\n")

    found_handles = await bruteforce_handles(sample_handles, concurrency=10)
    all_channels.update(found_handles.values())
    print(f"  Found: {len(found_handles)} active channels ({len(found_handles)/len(sample_handles):.0%} hit rate)")
    for handle, ch_id in list(found_handles.items())[:5]:
        print(f"    @{handle} → {ch_id}")

    # ── 10. RD Mix Playlists (Long-tail) ──
    print()
    print("━" * 70)
    print("  MODULE 10: RD Mix Playlists (Alternative Recommendations)")
    print("━" * 70)
    print()
    from mix_playlist import browse_mix

    mix_seeds = ["dQw4w9WgXcQ", "jNQXAC9IVRw"]
    connector = aiohttp.TCPConnector(limit=10, ttl_dns_cache=300, ssl=SSL_CONTEXT)
    async with aiohttp.ClientSession(connector=connector) as session:
        mix_total = set()
        for vid in mix_seeds:
            mix_ids = await browse_mix(session, vid, max_pages=1)
            new = set(mix_ids) - mix_total - all_discovered
            mix_total.update(mix_ids)
            print(f"  RD{vid}: {len(mix_ids)} videos ({len(new)} new)")

    all_discovered.update(mix_total)
    print(f"\n  Total from mixes: {len(mix_total)} unique videos")

    # ── Summary ──
    print()
    print("━" * 70)
    print("  SUMMARY")
    print("━" * 70)
    print()
    print(f"  Total unique video IDs discovered: {len(all_discovered)}")
    print(f"  Total unique channels discovered:  {len(all_channels)}")
    print()
    print("  DISCOVERY METHODS           | POC Yield  | Scale Estimate (2-4 wks)")
    print("  ────────────────────────────┼────────────┼─────────────────────────")
    print(f"  Common Crawl                | {cc_result['total_unique_ids']:>10} | 2-5 Billion")
    print(f"  UU Playlist                 | {uu_video_count:>10} | 5-10 Billion")
    print(f"  Search Enumeration          | {len(search_ids):>10} | 500M-1 Billion")
    print(f"  Graph Crawl (video BFS)     | {len(graph_ids):>10} | 2-5 Billion")
    print(f"  Comment Mining (channels)   | {len(comment_channels):>10} | 10M+ channels")
    print(f"  Channel Graph Expansion     | {len(expanded_channels):>10} | 50M+ channels")
    print(f"  Handle Brute-Force          | {len(found_handles):>10} | 1-5M channels")
    print(f"  RD Mix Playlists            | {len(mix_total):>10} | 1-3 Billion")
    print(f"  ────────────────────────────┼────────────┼─────────────────────────")
    print(f"  Thumbnail Validation        | {rps:>8.0f}/s | {rps * 32000 / 1e6:.1f}M/s @ 32k CPUs")
    print(f"  ────────────────────────────┼────────────┼─────────────────────────")
    print(f"  Total (deduplicated)        | {len(all_discovered):>10} | 10-15 Billion")
    print()
    print("  LONG-TAIL STRATEGY: Channel discovery → UU playlist expansion.")
    print(f"  {len(all_channels)} channels × ~100 videos each = ~{len(all_channels) * 100:,} potential video IDs")
    print("  Random brute-force is infeasible (1 hit per 1.23B random IDs).")
    print("  Instead: mine comments, crawl channel graph, brute-force handles.")

    # Save discovered IDs
    output = {
        "discovered_video_ids": list(all_discovered),
        "discovered_channel_ids": list(all_channels),
        "video_count": len(all_discovered),
        "channel_count": len(all_channels),
        "thumbnail_benchmark": stats,
    }
    with open("discovered_ids.json", "w") as f:
        json.dump(output, f, indent=2)
    print(f"\n  Results saved to discovered_ids.json")


if __name__ == "__main__":
    asyncio.run(run_all_demos())
