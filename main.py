# main.py -- run all 10 enumeration modules and print a summary
#
# Two phases: DISCOVERY (find candidate IDs from many sources) and
# VALIDATION (thumbnail CDN HEAD to confirm they exist).
# This POC runs each module's demo in sequence and collects results.

import asyncio
import time
import json


async def run_all_demos():
    print("=" * 70)
    print("  YOUTUBE VIDEO ID ENUMERATION -- PROOF OF CONCEPT")
    print("=" * 70)
    print()

    all_discovered = set()
    all_channels = set()

    # 1. video ID utilities
    print("-" * 70)
    print("  1. Video ID Utilities")
    print("-" * 70)
    print()
    from video_id import (
        is_valid_video_id,
        video_id_to_int,
        int_to_video_id,
        generate_random_video_id,
        extract_video_ids_from_text,
    )

    test_ids = ["dQw4w9WgXcQ", "jNQXAC9IVRw", "kJQP7kiw5Fk"]
    print("  Validation & round-trip:")
    for vid in test_ids:
        n = video_id_to_int(vid)
        rt = int_to_video_id(n)
        print(f"    {vid} -> int={n} -> {rt} (match={vid == rt})")

    print(f"\n  Random IDs:")
    for _ in range(5):
        rid = generate_random_video_id()
        print(f"    {rid} (valid={is_valid_video_id(rid)})")

    sample_text = "Watch https://youtube.com/watch?v=dQw4w9WgXcQ and https://youtu.be/jNQXAC9IVRw"
    extracted = extract_video_ids_from_text(sample_text)
    print(f"\n  Text extraction: {extracted}")

    # 2. common crawl
    print()
    print("-" * 70)
    print("  2. Common Crawl Extraction")
    print("-" * 70)
    print()
    from common_crawl import harvest_from_index

    cc_prefixes = [
        "youtube.com/watch?v=dQ*",
        "youtube.com/watch?v=jN*",
        "youtube.com/watch?v=kJ*",
        "youtube.com/watch?v=9b*",
        "youtube.com/watch?v=hT*",
    ]
    print(f"  Querying CC index for {len(cc_prefixes)} prefixes + WARC fetch...\n")
    cc_ids = await harvest_from_index(cc_prefixes, limit_per_prefix=20, concurrency=3, fetch_warc=True)
    print(f"\n  {len(cc_ids)} unique IDs from Common Crawl")
    all_discovered.update(cc_ids)

    # 3. thumbnail CDN probe
    print()
    print("-" * 70)
    print("  3. Thumbnail CDN Probe")
    print("-" * 70)
    print()
    from thumbnail_probe import probe_batch, benchmark_throughput

    known_valid = ["dQw4w9WgXcQ", "jNQXAC9IVRw", "kJQP7kiw5Fk", "9bZkp7q19f0"]
    random_invalid = [generate_random_video_id() for _ in range(15)]
    probe_ids = known_valid + random_invalid

    print(f"  Probing {len(known_valid)} known + {len(random_invalid)} random IDs...\n")
    results = await probe_batch(probe_ids, concurrency=10)

    for vid, exists, cl in results:
        marker = "+" if exists else "-"
        source = "known" if vid in known_valid else "random"
        print(f"    [{marker}] {vid}  CLen={cl:>8}  ({source})")

    valid = [v for v, e, _ in results if e]
    invalid = [v for v, e, _ in results if not e]
    print(f"\n  Valid: {len(valid)} | Invalid: {len(invalid)}")

    print(f"\n  Throughput benchmark (200 reqs)...")
    bench_ids = known_valid * 10 + [generate_random_video_id() for _ in range(160)]
    stats = await benchmark_throughput(bench_ids, concurrency=30)
    print(f"    {stats['requests_per_second']:.0f} req/s ({stats['total_checked']} in {stats['elapsed_seconds']}s)")

    rps = stats['requests_per_second']
    print(f"\n  Scale: {rps:.0f}/s per machine, {rps * 32000 / 1e6:.1f}M/s @ 32k CPUs")
    print(f"  10B IDs -> {10e9 / (rps * 32000) / 3600:.1f} hours")

    # 4. UU playlist
    print()
    print("-" * 70)
    print("  4. UU Playlist Enumeration")
    print("-" * 70)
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
            videos = await enumerate_channel_videos(session, channel_id, max_pages=2)
            uu_video_count += len(videos)
            print(f"  {name}: {channel_id} -> {playlist_id}")
            print(f"    {len(videos)} videos (2 pages)")
            if videos:
                print(f"    sample: {videos[:5]}")
                all_discovered.update(videos)
            print()

    # 5. search
    print("-" * 70)
    print("  5. Search Enumeration")
    print("-" * 70)
    print()
    from search_enum import systematic_search, generate_single_char_queries

    queries = generate_single_char_queries()[:5]
    print(f"  {len(queries)} queries: {queries}\n")

    search_ids, search_stats = await systematic_search(queries, concurrency=2, max_pages_per_query=1)
    print(f"  {len(search_ids)} unique IDs")
    if search_ids:
        print(f"  sample: {list(search_ids)[:5]}")
    all_discovered.update(search_ids)

    # 6. graph crawl
    print()
    print("-" * 70)
    print("  6. Recommendation Graph Crawl")
    print("-" * 70)
    print()
    from graph_crawl import bfs_crawl

    seeds = ["dQw4w9WgXcQ", "jNQXAC9IVRw"]
    print(f"  BFS from {len(seeds)} seeds, target 100\n")

    graph_ids = await bfs_crawl(seeds, max_videos=100, concurrency=3)
    print(f"\n  {len(graph_ids)} unique IDs")
    all_discovered.update(graph_ids)

    # 7. comment mining
    print()
    print("-" * 70)
    print("  7. Comment Mining")
    print("-" * 70)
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
    print(f"\n  {len(comment_channels)} channels, {len(comment_videos)} videos")

    # 8. channel graph expansion
    print()
    print("-" * 70)
    print("  8. Channel Graph Expansion")
    print("-" * 70)
    print()
    from channel_expand import bfs_channel_crawl

    expand_seeds = list(comment_channels)[:5] if comment_channels else ["UCX6OQ3DkcsbYNE6H8uQQuVA"]
    print(f"  BFS from {len(expand_seeds)} channels\n")

    expanded_channels, expanded_videos = await bfs_channel_crawl(
        expand_seeds, max_channels=50, concurrency=3
    )
    all_channels.update(expanded_channels)
    all_discovered.update(expanded_videos)
    print(f"\n  {len(expanded_channels)} channels, {len(expanded_videos)} homepage videos")

    # 9. handle brute-force
    print()
    print("-" * 70)
    print("  9. Handle Brute-Force")
    print("-" * 70)
    print()
    from handle_bruteforce import bruteforce_handles, generate_handles

    sample_handles = generate_handles(3)[:100]
    print(f"  trying {len(sample_handles)} 3-char handles...\n")

    found_handles = await bruteforce_handles(sample_handles, concurrency=10)
    all_channels.update(found_handles.values())
    print(f"  {len(found_handles)} hits ({len(found_handles)/len(sample_handles):.0%})")
    for handle, ch_id in list(found_handles.items())[:5]:
        print(f"    @{handle} -> {ch_id}")

    # 10. RD mix playlists
    print()
    print("-" * 70)
    print("  10. RD Mix Playlists")
    print("-" * 70)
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
    print(f"\n  {len(mix_total)} unique from mixes")

    # 11. wayback machine CDX
    print()
    print("-" * 70)
    print("  11. Wayback Machine CDX")
    print("-" * 70)
    print()
    from wayback_cdx import harvest_wayback_ids

    wb_prefixes = ["dQ", "jN", "kJ", "9b", "hT", "Lx", "mR", "Zp"]
    print(f"  Querying {len(wb_prefixes)} CDX prefixes...\n")
    wayback_ids = await harvest_wayback_ids(wb_prefixes, limit_per_prefix=500, concurrency=2)
    new_wayback = wayback_ids - all_discovered
    all_discovered.update(wayback_ids)
    print(f"\n  {len(wayback_ids)} unique IDs ({len(new_wayback)} new)")

    # summary
    print()
    print("=" * 70)
    print("  SUMMARY")
    print("=" * 70)
    print()
    print(f"  {len(all_discovered)} unique video IDs")
    print(f"  {len(all_channels)} unique channels")
    print()
    print("  Method                      | POC        | At Scale (2-4 wks)")
    print("  ----------------------------+------------+--------------------")
    print(f"  Common Crawl                | {len(cc_ids):>10} | 2-5B")
    print(f"  UU Playlist                 | {uu_video_count:>10} | 5-10B")
    print(f"  Search                      | {len(search_ids):>10} | 500M-1B")
    print(f"  Graph Crawl                 | {len(graph_ids):>10} | 2-5B")
    print(f"  Comment Mining (channels)   | {len(comment_channels):>10} | 10M+ ch")
    print(f"  Channel Expansion           | {len(expanded_channels):>10} | 50M+ ch")
    print(f"  Handle Brute-Force          | {len(found_handles):>10} | 1-5M ch")
    print(f"  RD Mix Playlists            | {len(mix_total):>10} | 1-3B")
    print(f"  Wayback CDX                 | {len(wayback_ids):>10} | 500M-2B")
    print(f"  ----------------------------+------------+--------------------")
    print(f"  Thumbnail validation        | {rps:>8.0f}/s | {rps * 32000 / 1e6:.1f}M/s @ 32k")
    print(f"  ----------------------------+------------+--------------------")
    print(f"  Total (deduped)             | {len(all_discovered):>10} | 10-15B")
    print()
    print(f"  Long-tail: {len(all_channels)} channels x ~100 vids = ~{len(all_channels) * 100:,} IDs")
    print(f"  Random brute-force is useless (1 hit per 1.23B random IDs).")
    print(f"  Better: comments -> channels -> UU playlists.")

    output = {
        "discovered_video_ids": list(all_discovered),
        "discovered_channel_ids": list(all_channels),
        "video_count": len(all_discovered),
        "channel_count": len(all_channels),
        "thumbnail_benchmark": stats,
    }
    with open("discovered_ids.json", "w") as f:
        json.dump(output, f, indent=2)
    print(f"\n  saved to discovered_ids.json")


if __name__ == "__main__":
    asyncio.run(run_all_demos())
