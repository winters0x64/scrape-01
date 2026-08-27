# config.py -- shared constants

import re
import ssl
import string

# video IDs: 64-bit int -> 11 chars of url-safe base64. last char is
# constrained because 11*6 = 66 bits but only 64 are used (top 2 = 0)
VALID_LAST_CHARS = "AEIMQUYcgkosw048"
VIDEO_ID_ALPHABET = string.ascii_uppercase + string.ascii_lowercase + string.digits + "-_"
VIDEO_ID_LENGTH = 11
VIDEO_ID_REGEX = re.compile(r"^[A-Za-z0-9_-]{10}[AEIMQUYcgkosw048]$")

# thumbnail CDN -- HEAD gives us Content-Length without downloading the image.
# valid video -> real thumbnail (10-200KB), invalid -> gray placeholder (~1KB)
THUMBNAIL_URL_TEMPLATE = "https://i.ytimg.com/vi/{video_id}/hqdefault.jpg"
THUMBNAIL_VALID_THRESHOLD = 2000

# innertube -- youtube's internal API, no quota unlike Data API v3
INNERTUBE_API_BASE = "https://www.youtube.com/youtubei/v1"
INNERTUBE_CLIENT_CONFIG = {
    "client": {
        "clientName": "WEB",
        "clientVersion": "2.20260826.01.00",
        "hl": "en",
        "gl": "US",
    }
}

# skip cert verification -- anaconda/corporate proxy issues
SSL_CONTEXT = ssl.create_default_context()
SSL_CONTEXT.check_hostname = False
SSL_CONTEXT.verify_mode = ssl.CERT_NONE

DEFAULT_CONCURRENCY = 50
DEFAULT_TIMEOUT = 10
