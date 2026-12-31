"""Raw peer/configuration input checks, before model or URL normalization."""

import ipaddress
import json
import math
import re
import unicodedata
from urllib.parse import urlsplit

import httpx
from pydantic import HttpUrl, TypeAdapter


class WireValidationError(ValueError):
    """Invalid raw JSON or root endpoint; safe to map to input errors."""


class NonObjectJSONError(WireValidationError):
    """Well-formed JSON whose top-level value is not an object."""


def _unique_pairs(items):
    result = {}
    for key, value in items:
        if key in result:
            raise WireValidationError("Duplicate JSON key")
        result[key] = value
    return result


def _reject_constant(_):
    raise WireValidationError("Invalid JSON constant")


def _finite_float(raw):
    value = float(raw)
    if not math.isfinite(value):
        raise WireValidationError("Non-finite JSON number")
    return value


def strict_json_object(raw: bytes | str) -> dict[str, object]:
    """Validate original UTF-8 JSON, rejecting duplicates at every depth."""
    try:
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        else:
            raw.encode("utf-8")
        value = json.loads(raw, object_pairs_hook=_unique_pairs,
                           parse_constant=_reject_constant, parse_float=_finite_float)
    except WireValidationError:
        raise
    except (ValueError, RecursionError):
        raise WireValidationError("Invalid JSON object") from None
    if not isinstance(value, dict):
        raise NonObjectJSONError("Expected a JSON object")
    return value


_URL_ADAPTER = TypeAdapter(HttpUrl)
_DNS_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_AUTHORITY = re.compile(r"(\[[^\[\]]+\]|[^:\[\]]+)(?::([0-9]+))?")


def canonical_root_origin(address: str) -> str:
    """Return a syntactic HTTP(S) origin for comparison, never for rewriting."""
    try:
        address.encode("utf-8")
        if any(c in address for c in "@%\\?#") or any(
            c.isspace() or unicodedata.category(c) in ("Cc", "Cf") for c in address
        ):
            raise ValueError
        url = urlsplit(address)
        if url.scheme not in ("http", "https") or url.path not in ("", "/"):
            raise ValueError
        match = _AUTHORITY.fullmatch(url.netloc)
        if match is None:
            raise ValueError
        raw_host, raw_port = match.groups()
        port = int(raw_port) if raw_port is not None else None
        if port is not None and not 1 <= port <= 65535:
            raise ValueError
        # Validate raw host/brackets before Pydantic can normalize them.
        if raw_host.startswith("["):
            host = f"[{ipaddress.IPv6Address(raw_host[1:-1]).compressed}]"
        else:
            # Reject compatibility and normalization tricks before the URL
            # library can silently rewrite a different raw hostname.
            if unicodedata.normalize("NFKC", raw_host) != raw_host:
                raise ValueError
            host = None

        typed = _URL_ADAPTER.validate_python(address)
        # Pure parsing: require a hostname the existing HTTP transport can
        # actually represent, including valid IDNA rather than permissive
        # URL-parser substitutions. No DNS or network access occurs here.
        transport_host = httpx.URL(address).raw_host.decode("ascii").lower()
        if host is None:
            normalized = typed.host.lower()
            if transport_host != normalized:
                raise ValueError
            try:
                ip = ipaddress.IPv4Address(normalized)
            except ValueError:
                host = normalized.removesuffix(".")
                if len(host) > 253 or not all(
                    _DNS_LABEL.fullmatch(label) for label in host.split(".")
                ):
                    raise ValueError
            else:
                # URL parsers may accept abbreviated, integer, hexadecimal
                # or octal IPv4. Require the original unambiguous spelling.
                if raw_host != str(ip):
                    raise ValueError
                host = str(ip)
        else:
            ip = ipaddress.IPv6Address(raw_host[1:-1])
            if (ipaddress.IPv6Address(typed.host[1:-1]) != ip
                    or ipaddress.IPv6Address(transport_host) != ip):
                raise ValueError
    except (ValueError, httpx.InvalidURL):
        raise WireValidationError("Invalid node base URL") from None
    default = 80 if url.scheme == "http" else 443
    suffix = "" if port is None or port == default else f":{port}"
    return f"{url.scheme}://{host}{suffix}"
