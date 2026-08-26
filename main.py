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
        analyze_id_distribution,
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

    all_discovered = set(cc_result['all_ids'])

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

    # ── Summary ──
    print()
    print("━" * 70)
    print("  SUMMARY")
    print("━" * 70)
    print()
    print(f"  Total unique video IDs discovered in this POC run: {len(all_discovered)}")
    print()
    print("  Method               | POC Yield | Scale Estimate (2-4 wks)")
    print("  ─────────────────────┼───────────┼─────────────────────────")
    print(f"  Common Crawl         | {cc_result['total_unique_ids']:>9} | 2-5 Billion")
    print(f"  UU Playlist          | {sum(1 for _ in all_discovered):>9} | 5-10 Billion")
    print(f"  Search Enumeration   | {len(search_ids):>9} | 500M-1 Billion")
    print(f"  Graph Crawl          | {len(graph_ids):>9} | 2-5 Billion")
    print(f"  Thumbnail Validation | {stats['requests_per_second']:>7}/s | {rps * 32000 / 1e6:.1f}M/s @ 32k CPUs")
    print(f"  ─────────────────────┼───────────┼─────────────────────────")
    print(f"  Total (deduplicated) | {len(all_discovered):>9} | 10-15 Billion")
    print()
    print("  The bottleneck at scale is proxy count and compute, not rate limiting.")
    print("  Adding more CPUs and proxies linearly increases throughput.")

    # Save discovered IDs
    output = {
        "discovered_ids": list(all_discovered),
        "count": len(all_discovered),
        "thumbnail_benchmark": stats,
    }
    with open("discovered_ids.json", "w") as f:
        json.dump(output, f, indent=2)
    print(f"\n  Results saved to discovered_ids.json")


if __name__ == "__main__":
    asyncio.run(run_all_demos())
