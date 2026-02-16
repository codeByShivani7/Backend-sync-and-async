"""
Security utilities for callback delivery.

Covers two concerns:
  1. HMAC signatures – so the callback receiver can verify the payload
     came from this service and was not tampered with.
  2. URL validation – blocks obviously dangerous targets (SSRF
     prevention) and ensures the scheme is allowed.
"""

import hashlib
import hmac
import ipaddress
import socket
from typing import FrozenSet, Set, Tuple
from urllib.parse import urlparse


def generate_hmac_signature(payload: str, secret: str) -> str:
    """
    Produce an HMAC-SHA256 hex digest over *payload* using *secret*.

    The callback receiver should recompute this over the raw request
    body and compare in constant time.
    """
    return hmac.new(
        secret.encode("utf-8"),
        payload.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def validate_callback_url(
    url: str,
    allowed_schemes: Set[str] = frozenset({"http", "https"}),
    block_private: bool = False,
) -> Tuple[bool, str]:
    """
    Return ``(True, "")`` when the URL is acceptable, or
    ``(False, "<reason>")`` otherwise.

    Checks performed:
      • Parseable URL
      • Scheme in allowed set
      • Non-empty hostname
      • Optionally: hostname must not resolve to a private / loopback IP
    """
    try:
        parsed = urlparse(url)
    except Exception:
        return False, "Malformed URL"

    if not parsed.scheme:
        return False, "URL must include a scheme (http or https)"

    if parsed.scheme not in allowed_schemes:
        return False, f"Scheme '{parsed.scheme}' not allowed (use {allowed_schemes})"

    if not parsed.hostname:
        return False, "URL must include a hostname"

    # ── SSRF mitigation ─────────────────────────────────────────────
    if block_private:
        try:
            resolved_ip = socket.gethostbyname(parsed.hostname)
            addr = ipaddress.ip_address(resolved_ip)
            if addr.is_private or addr.is_loopback or addr.is_reserved:
                return (
                    False,
                    "Callbacks to private / loopback / reserved IPs are blocked",
                )
        except socket.gaierror:
            return False, f"Cannot resolve hostname '{parsed.hostname}'"

    return True, ""
