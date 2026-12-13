"""Webhook destination policy and SSRF protection (spec §7.2, invariant I10).

Two stages:

* :meth:`UrlPolicy.check_syntax` — at POST time and before every attempt, no DNS;
* :meth:`UrlPolicy.check_addresses` — before every attempt, on *all* A/AAAA records.
  A single forbidden address rejects the whole answer.
"""

from __future__ import annotations

import ipaddress
import re
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Final
from urllib.parse import urlsplit

from payments.domain.constants import (
    MAX_WEBHOOK_URL_LENGTH,
    MOCK_WEBHOOK_URL,
    AppEnv,
    WebhookUrlPolicy,
)

type IPAddress = ipaddress.IPv4Address | ipaddress.IPv6Address

_LABEL_RE: Final = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_NUMERIC_LIKE_RE: Final = re.compile(r"(?:0x[0-9a-f]*|[0-9]+)")
_MAX_HOSTNAME: Final = 253
_DEFAULT_PORTS: Final = {"http": 80, "https": 443}
_MOCK_ENVS: Final = frozenset({AppEnv.LOCAL, AppEnv.TEST})
_TUNNEL_NETWORKS: Final = (
    ipaddress.ip_network("64:ff9b::/96"),  # NAT64
    ipaddress.ip_network("64:ff9b:1::/48"),  # local-use NAT64
    ipaddress.ip_network("2002::/16"),  # 6to4
    ipaddress.ip_network("2001::/32"),  # Teredo
    ipaddress.ip_network("::/96"),  # IPv4-compatible (deprecated)
)


class DestinationForbidden(Exception):
    """The destination violates the policy. ``reason`` is a safe code, never the URL."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class PolicyConfigError(ValueError):
    """Incompatible policy configuration; the process must not start."""


@dataclass(frozen=True, slots=True)
class Destination:
    url: str
    scheme: str
    host: str
    port: int
    ip_literal: IPAddress | None
    is_mock: bool


def is_public_address(address: IPAddress) -> bool:
    """Only global unicast; IPv4-mapped/compatible and tunnel prefixes are never trusted."""
    if isinstance(address, ipaddress.IPv6Address):
        if address.ipv4_mapped is not None:
            return False
        if any(address in network for network in _TUNNEL_NETWORKS):
            return False
        if address.is_site_local:
            return False
    return (
        address.is_global
        and not address.is_multicast
        and not address.is_reserved
        and not address.is_loopback
        and not address.is_link_local
        and not address.is_private
        and not address.is_unspecified
    )


def _ipv4_or_none(host: str) -> ipaddress.IPv4Address | None:
    try:
        return ipaddress.IPv4Address(host)
    except ValueError:
        return None


def _parse_host(raw_host: str) -> tuple[str, IPAddress | None]:
    if raw_host.startswith("["):
        if not raw_host.endswith("]"):
            raise DestinationForbidden("invalid_host")
        try:
            return raw_host[1:-1].lower(), ipaddress.IPv6Address(raw_host[1:-1])
        except ValueError:
            raise DestinationForbidden("invalid_host") from None
    host = raw_host.lower()
    literal = _ipv4_or_none(host)
    if literal is not None:
        return host, literal
    if not host or len(host) > _MAX_HOSTNAME or host.endswith("."):
        raise DestinationForbidden("invalid_host")
    labels = host.split(".")
    if any(_LABEL_RE.fullmatch(label) is None for label in labels):
        raise DestinationForbidden("invalid_host")
    # 0x7f.1, 2130706433, 127.1 and friends: numeric hosts that are not canonical IPv4
    if _NUMERIC_LIKE_RE.fullmatch(labels[-1]) is not None:
        raise DestinationForbidden("ambiguous_host")
    return host, None


def _split_netloc(netloc: str) -> tuple[str, str | None]:
    if netloc.startswith("["):
        end = netloc.find("]")
        if end == -1:
            raise DestinationForbidden("invalid_host")
        rest = netloc[end + 1 :]
        if rest and not rest.startswith(":"):
            raise DestinationForbidden("invalid_host")
        return netloc[: end + 1], rest[1:] if rest else None
    if netloc.count(":") > 1:
        raise DestinationForbidden("invalid_host")
    host, sep, port = netloc.partition(":")
    return host, port if sep else None


def _split(url: str) -> Destination:
    if not url or len(url) > MAX_WEBHOOK_URL_LENGTH:
        raise DestinationForbidden("invalid_url")
    if any(not 0x21 <= ord(char) <= 0x7E for char in url) or "\\" in url:
        raise DestinationForbidden("invalid_characters")
    if url.startswith("http://"):
        scheme = "http"
    elif url.startswith("https://"):
        scheme = "https"
    else:
        raise DestinationForbidden("invalid_scheme")
    if "#" in url:
        raise DestinationForbidden("fragment_not_allowed")
    try:
        parts = urlsplit(url)
    except ValueError:
        raise DestinationForbidden("invalid_host") from None
    netloc = parts.netloc
    if not netloc or "@" in netloc:
        raise DestinationForbidden("userinfo_not_allowed" if "@" in netloc else "invalid_host")
    if "%" in netloc:
        raise DestinationForbidden("ambiguous_host")
    if parts.path and not parts.path.startswith("/"):
        raise DestinationForbidden("invalid_url")
    raw_host, raw_port = _split_netloc(netloc)
    if raw_port is None:
        port = _DEFAULT_PORTS[scheme]
    elif raw_port.isdigit() and len(raw_port) <= 5 and 1 <= int(raw_port) <= 65535:
        port = int(raw_port)
    else:
        raise DestinationForbidden("invalid_port")
    host, literal = _parse_host(raw_host)
    return Destination(url, scheme, host, port, literal, is_mock=False)


class UrlPolicy:
    def __init__(
        self,
        mode: WebhookUrlPolicy,
        app_env: AppEnv,
        allowed_urls: Iterable[str] = (),
    ) -> None:
        allowed = frozenset(allowed_urls)
        if app_env is AppEnv.PRODUCTION and mode is not WebhookUrlPolicy.ALLOWLIST:
            raise PolicyConfigError("production requires the allowlist policy")
        if mode is WebhookUrlPolicy.ALLOWLIST:
            if not allowed:
                raise PolicyConfigError("allowlist policy requires WEBHOOK_ALLOWED_URLS")
            if MOCK_WEBHOOK_URL in allowed:
                raise PolicyConfigError("mock exception is not allowed with the allowlist")
            for item in allowed:
                self._check_allowlist_entry(item)
        self.mode = mode
        self.app_env = app_env
        self.allowed_urls = allowed

    @staticmethod
    def _check_allowlist_entry(url: str) -> None:
        try:
            dest = _split(url)
        except DestinationForbidden as exc:
            raise PolicyConfigError(f"invalid allowlist entry: {exc.reason}") from None
        parts = urlsplit(url)
        if dest.scheme != "https" or dest.port != 443 or parts.query or "?" in url:
            raise PolicyConfigError("allowlist entries must be https on port 443 without query")
        if not parts.path.startswith("/"):
            raise PolicyConfigError("allowlist entries need a fixed path")
        if dest.ip_literal is not None and not is_public_address(dest.ip_literal):
            raise PolicyConfigError("allowlist entry points to a non-public address")

    def mock_exception_applies(self, url: str) -> bool:
        return (
            self.mode is WebhookUrlPolicy.ANY_PUBLIC
            and self.app_env in _MOCK_ENVS
            and url == MOCK_WEBHOOK_URL
        )

    def check_syntax(self, url: str) -> Destination:
        """Syntactic policy check, without DNS. Raises :class:`DestinationForbidden`."""
        dest = _split(url)
        if self.mode is WebhookUrlPolicy.ALLOWLIST and url not in self.allowed_urls:
            raise DestinationForbidden("not_in_allowlist")
        if dest.ip_literal is not None and not is_public_address(dest.ip_literal):
            raise DestinationForbidden("address_forbidden")
        if self.mock_exception_applies(url):
            return Destination(
                dest.url, dest.scheme, dest.host, dest.port, dest.ip_literal, is_mock=True
            )
        return dest

    @staticmethod
    def check_addresses(destination: Destination, addresses: Iterable[str]) -> list[IPAddress]:
        """Validate every resolved address. Mixed answers are rejected as a whole."""
        parsed: list[IPAddress] = []
        for text in addresses:
            try:
                parsed.append(ipaddress.ip_address(text))
            except ValueError:
                raise DestinationForbidden("invalid_address") from None
        if not parsed:
            raise DestinationForbidden("no_address")
        if destination.is_mock:
            return parsed
        if not all(is_public_address(address) for address in parsed):
            raise DestinationForbidden("address_forbidden")
        return parsed
