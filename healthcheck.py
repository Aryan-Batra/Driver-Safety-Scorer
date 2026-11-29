#!/usr/bin/env python3
"""Container liveness probe for the Driver Safety Scorer.

Hits the service's /healthz endpoint and exits 0 only on HTTP 200. The slim
base image ships no curl/wget, so this uses the standard library instead.

Exit codes:
    0 - service reports healthy
    1 - service reports unhealthy, unreachable, or timed out

Used by the Dockerfile HEALTHCHECK. Kept as a file rather than an inline
one-liner so the probe logic stays readable and independently testable.
"""

from __future__ import annotations

import os
import sys
import urllib.error
import urllib.request

HEALTH_PATH = "/healthz"
DEFAULT_PORT = "8080"
TIMEOUT_SECONDS = 4


def probe(port: str, timeout: float = TIMEOUT_SECONDS) -> bool:
    """Return True if /healthz responds 200 within ``timeout`` seconds."""
    url = f"http://127.0.0.1:{port}{HEALTH_PATH}"
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return resp.status == 200
    except (urllib.error.URLError, OSError, ValueError):
        # Connection refused, DNS failure, timeout, malformed URL — all mean
        # "not healthy" as far as the probe is concerned.
        return False


def main() -> int:
    port = os.getenv("HEALTH_SERVER_PORT", DEFAULT_PORT)
    healthy = probe(port)
    print("healthz: OK" if healthy else "healthz: FAILED", file=sys.stderr)
    return 0 if healthy else 1


if __name__ == "__main__":
    sys.exit(main())
