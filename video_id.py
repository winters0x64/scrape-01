"""
YouTube Video ID utilities — validation, generation, and structural analysis.

YouTube assigns each video a 64-bit integer, encoded as an 11-character base64 string.
The encoding uses URL-safe base64: A-Za-z0-9 plus hyphen and underscore (64 symbols).

Key structural insight: since 11 base64 chars encode 66 bits but YouTube uses only 64,
the last character is constrained to 16 possible values (the two MSBs of the last
6-bit group are always zero). This constraint alone cuts the naive search space by 4x,
and lets us instantly reject 75% of randomly generated candidate IDs.

Ref: https://wiki.archiveteam.org/index.php/YouTube/Technical_details
"""

import os
import re
import struct
import random
from config import VIDEO_ID_ALPHABET, VIDEO_ID_LENGTH, VIDEO_ID_REGEX, VALID_LAST_CHARS


def is_valid_video_id(video_id: str) -> bool:
    """
    Check if a string matches the structural format of a YouTube video ID.
    This does NOT check if the video exists — only that the ID is well-formed.

    We use this as a fast pre-filter before making any network requests.
    Rejecting structurally invalid IDs saves network round-trips.
    """
    return bool(VIDEO_ID_REGEX.match(video_id))


# The base64 decode/encode table for YouTube's URL-safe alphabet.
_B64_CHARS = VIDEO_ID_ALPHABET
_CHAR_TO_VAL = {c: i for i, c in enumerate(_B64_CHARS)}


def video_id_to_int(video_id: str) -> int:
    """
    Decode a YouTube video ID back to its underlying 64-bit integer.

    Why this matters: by converting known IDs to integers, we can analyze
    their distribution in the 64-bit space. If YouTube's ID generation
    clusters in certain ranges (e.g., sequential allocation from a counter),
    we can focus our probing on those "hot zones" instead of searching
    the entire 2^64 space. This turns an impossible brute-force into a
    targeted search.
    """
    val = 0
    for c in video_id:
        val = val * 64 + _CHAR_TO_VAL[c]
    # Drop the top 2 bits (66-bit encoding → 64-bit value)
    return val >> 2


def int_to_video_id(n: int) -> str:
    """
    Encode a 64-bit integer as a YouTube video ID.

    This is the inverse of video_id_to_int. We use it to generate candidate
    IDs for probing — given a target integer, produce the ID string and check
    if a video exists at that ID via the thumbnail CDN.
    """
    # Shift left 2 bits (64-bit value → 66-bit encoding, bottom 2 bits zero)
    n = n << 2
    chars = []
    for _ in range(VIDEO_ID_LENGTH):
        chars.append(_B64_CHARS[n % 64])
        n //= 64
    return "".join(reversed(chars))


def generate_random_video_id() -> str:
    """
    Generate a random structurally-valid YouTube video ID.

    The hit rate for random IDs is abysmal (~15B / 2^64 ≈ 0.0000001%),
    so this is NOT useful for discovery on its own. We use it primarily
    for benchmarking the thumbnail probe throughput — we need a mix of
    valid and invalid IDs to test our detection logic.
    """
    # Generate a random 64-bit integer
    n = random.getrandbits(64)
    return int_to_video_id(n)


def extract_video_ids_from_text(text: str) -> set[str]:
    """
    Extract all YouTube video IDs from a blob of text (HTML, URLs, etc).

    This is the workhorse for Common Crawl extraction and any text-based
    source of video IDs. We match all known URL patterns YouTube uses:
    - youtube.com/watch?v=XXXXXXXXXXX
    - youtu.be/XXXXXXXXXXX
    - youtube.com/embed/XXXXXXXXXXX
    - youtube.com/v/XXXXXXXXXXX
    - youtube.com/shorts/XXXXXXXXXXX

    Every matched ID is validated structurally before inclusion to avoid
    false positives from similarly-formatted strings.
    """
    patterns = [
        r'(?:youtube\.com/watch\?[^\s]*v=)([A-Za-z0-9_-]{11})',
        r'(?:youtu\.be/)([A-Za-z0-9_-]{11})',
        r'(?:youtube\.com/embed/)([A-Za-z0-9_-]{11})',
        r'(?:youtube\.com/v/)([A-Za-z0-9_-]{11})',
        r'(?:youtube\.com/shorts/)([A-Za-z0-9_-]{11})',
    ]
    ids = set()
    for pattern in patterns:
        for match in re.finditer(pattern, text):
            vid = match.group(1)
            if is_valid_video_id(vid):
                ids.add(vid)
    return ids


def analyze_id_distribution(video_ids: list[str]) -> dict:
    """
    Analyze the numeric distribution of a set of known video IDs.

    This reveals whether YouTube's ID generation has exploitable structure.
    If IDs cluster in certain ranges of the 64-bit space, we can target
    our thumbnail probing to those regions instead of searching uniformly.

    Returns statistics about the integer values: min, max, mean, stddev,
    and a histogram of which "buckets" of the 64-bit space are populated.
    """
    if not video_ids:
        return {}

    values = [video_id_to_int(vid) for vid in video_ids if is_valid_video_id(vid)]
    values.sort()

    n = len(values)
    mean = sum(values) / n
    variance = sum((v - mean) ** 2 for v in values) / n
    stddev = variance ** 0.5

    # Bucket into 256 bins across the 64-bit space
    bucket_size = 2**64 // 256
    buckets = [0] * 256
    for v in values:
        buckets[min(v // bucket_size, 255)] += 1

    # Find the densest buckets — these are the "hot zones" worth probing
    top_buckets = sorted(range(256), key=lambda i: buckets[i], reverse=True)[:20]

    return {
        "count": n,
        "min": values[0],
        "max": values[-1],
        "mean": mean,
        "stddev": stddev,
        "coverage": (values[-1] - values[0]) / 2**64,
        "top_20_buckets": [(b, buckets[b]) for b in top_buckets],
        "bucket_size": bucket_size,
    }


if __name__ == "__main__":
    # Quick self-test
    print("=== Video ID Utilities Self-Test ===\n")

    # Test known valid IDs
    test_ids = ["dQw4w9WgXcQ", "jNQXAC9IVRw", "kJQP7kiw5Fk"]
    for vid in test_ids:
        valid = is_valid_video_id(vid)
        n = video_id_to_int(vid) if valid else None
        roundtrip = int_to_video_id(n) if n is not None else None
        print(f"  {vid}: valid={valid}, int={n}, roundtrip={roundtrip}, match={vid == roundtrip}")

    # Test random generation
    print(f"\n  5 random IDs:")
    for _ in range(5):
        rid = generate_random_video_id()
        print(f"    {rid} (valid={is_valid_video_id(rid)})")

    # Test extraction from text
    sample_text = """
    Check out https://www.youtube.com/watch?v=dQw4w9WgXcQ and also
    https://youtu.be/jNQXAC9IVRw plus this embed
    https://youtube.com/embed/kJQP7kiw5Fk
    """
    extracted = extract_video_ids_from_text(sample_text)
    print(f"\n  Extracted from text: {extracted}")
