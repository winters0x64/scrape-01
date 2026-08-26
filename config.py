"""
Shared constants and configuration for the YouTube video ID enumeration POC.
"""

import re
import ssl
import string

# YouTube video IDs are 64-bit integers encoded in a URL-safe base64 alphabet.
# The alphabet is: A-Z, a-z, 0-9, hyphen (-), underscore (_) — 64 characters total.
# An 11-character base64 string encodes 66 bits, but YouTube only uses 64 bits.
# This means the last character can only take 1 of 16 values (the top 2 bits are always 0).
VALID_LAST_CHARS = "AEIMQUYcgkosw048"
# Standard URL-safe base64: uppercase A-Z first, then lowercase a-z, then 0-9, then - _
VIDEO_ID_ALPHABET = string.ascii_uppercase + string.ascii_lowercase + string.digits + "-_"
VIDEO_ID_LENGTH = 11
VIDEO_ID_REGEX = re.compile(r"^[A-Za-z0-9_-]{10}[AEIMQUYcgkosw048]$")

# Thumbnail CDN endpoint — served by Google's global CDN edge network.
# This is the core insight: CDN endpoints are designed for massive throughput
# and have significantly less rate limiting than youtube.com app servers.
# A HEAD request returns Content-Length without downloading the image body.
THUMBNAIL_URL_TEMPLATE = "https://i.ytimg.com/vi/{video_id}/hqdefault.jpg"

# When a video ID is invalid, the CDN returns a default gray placeholder image.
# This placeholder is 120x90 pixels and weighs ~1-2 KB.
# Real thumbnails are typically 10-200 KB. We use 2000 bytes as the threshold.
THUMBNAIL_VALID_THRESHOLD = 2000

# InnerTube API — YouTube's internal API used by the web frontend.
# Unlike the official Data API v3, InnerTube has no published quota limits
# because it's designed to handle millions of concurrent browser sessions.
INNERTUBE_API_BASE = "https://www.youtube.com/youtubei/v1"
INNERTUBE_CLIENT_CONFIG = {
    "client": {
        "clientName": "WEB",
        "clientVersion": "2.20260801.01.00",
        "hl": "en",
        "gl": "US",
    }
}

# SSL context — some environments (corporate proxies, Anaconda Python) have
# certificate issues with Google's CDN. For the POC we skip verification.
# In production with datacenter proxies, this isn't needed.
SSL_CONTEXT = ssl.create_default_context()
SSL_CONTEXT.check_hostname = False
SSL_CONTEXT.verify_mode = ssl.CERT_NONE

# Concurrency settings for the POC (would be much higher in production)
DEFAULT_CONCURRENCY = 50
DEFAULT_TIMEOUT = 10
