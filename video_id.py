# video_id.py -- encode/decode/validate youtube video IDs
#
# IDs are 64-bit ints encoded as 11-char url-safe base64.
# ref: https://wiki.archiveteam.org/index.php/YouTube/Technical_details

import random
import re
from config import VIDEO_ID_ALPHABET, VIDEO_ID_LENGTH, VIDEO_ID_REGEX, VALID_LAST_CHARS


def is_valid_video_id(video_id: str) -> bool:
    """Format check only -- doesn't verify the video actually exists."""
    return bool(VIDEO_ID_REGEX.match(video_id))


_B64_CHARS = VIDEO_ID_ALPHABET
_CHAR_TO_VAL = {c: i for i, c in enumerate(_B64_CHARS)}


def video_id_to_int(video_id: str) -> int:
    """Decode an 11-char video ID to its underlying 64-bit integer."""
    val = 0
    for c in video_id:
        val = val * 64 + _CHAR_TO_VAL[c]
    return val >> 2


def int_to_video_id(n: int) -> str:
    """Encode a 64-bit integer as an 11-char video ID."""
    n = n << 2
    chars = []
    for _ in range(VIDEO_ID_LENGTH):
        chars.append(_B64_CHARS[n % 64])
        n //= 64
    return "".join(reversed(chars))


def generate_random_video_id() -> str:
    """Random valid-format ID. Almost certainly won't correspond to a real video."""
    return int_to_video_id(random.getrandbits(64))


def extract_video_ids_from_text(text: str) -> set[str]:
    """Pull video IDs out of URLs in arbitrary text (HTML, markdown, whatever)."""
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
    """Check if known IDs cluster in certain ranges of the 64-bit space."""
    if not video_ids:
        return {}

    values = sorted(video_id_to_int(vid) for vid in video_ids if is_valid_video_id(vid))
    n = len(values)
    mean = sum(values) / n
    variance = sum((v - mean) ** 2 for v in values) / n

    bucket_size = 2**64 // 256
    buckets = [0] * 256
    for v in values:
        buckets[min(v // bucket_size, 255)] += 1

    top_buckets = sorted(range(256), key=lambda i: buckets[i], reverse=True)[:20]

    return {
        "count": n,
        "min": values[0],
        "max": values[-1],
        "mean": mean,
        "stddev": variance ** 0.5,
        "coverage": (values[-1] - values[0]) / 2**64,
        "top_20_buckets": [(b, buckets[b]) for b in top_buckets],
        "bucket_size": bucket_size,
    }


if __name__ == "__main__":
    print("=== Video ID Utilities Self-Test ===\n")

    test_ids = ["dQw4w9WgXcQ", "jNQXAC9IVRw", "kJQP7kiw5Fk"]
    for vid in test_ids:
        valid = is_valid_video_id(vid)
        n = video_id_to_int(vid) if valid else None
        roundtrip = int_to_video_id(n) if n is not None else None
        print(f"  {vid}: valid={valid}, int={n}, roundtrip={roundtrip}, match={vid == roundtrip}")

    print(f"\n  5 random IDs:")
    for _ in range(5):
        rid = generate_random_video_id()
        print(f"    {rid} (valid={is_valid_video_id(rid)})")

    sample_text = """
    Check out https://www.youtube.com/watch?v=dQw4w9WgXcQ and also
    https://youtu.be/jNQXAC9IVRw plus this embed
    https://youtube.com/embed/kJQP7kiw5Fk
    """
    extracted = extract_video_ids_from_text(sample_text)
    print(f"\n  Extracted from text: {extracted}")
