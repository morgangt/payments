"""Pinning properties of the webhook transport over arbitrary DNS answers (spec §7.2, I10)."""

from __future__ import annotations

import asyncio
import ipaddress
from collections.abc import Iterable

import httpcore
import pytest
from hypothesis import given
from hypothesis import strategies as st

from payments.adapters.http_transport import WebhookTransport
from payments.adapters.urlpolicy import UrlPolicy, is_public_address
from payments.domain.constants import AppEnv, DeliveryError, WebhookUrlPolicy

pytestmark = pytest.mark.property

URL = "https://hooks.example.com/payments"
POLICIES = st.sampled_from(
    [
        UrlPolicy(WebhookUrlPolicy.ANY_PUBLIC, AppEnv.LOCAL),
        UrlPolicy(WebhookUrlPolicy.ALLOWLIST, AppEnv.PRODUCTION, [URL]),
    ]
)
# Biased towards the interesting ranges: loopback, private, link-local, mapped, global.
interesting = st.sampled_from(
    [
        "127.0.0.1",
        "10.0.0.1",
        "169.254.169.254",
        "::1",
        "fe80::1",
        "::ffff:10.0.0.1",
        "93.184.215.14",
        "2606:4700:4700::1111",
    ]
)
addresses = st.one_of(
    interesting,
    st.ip_addresses(v=4).map(str),
    st.ip_addresses(v=6).map(str),
)


class Recorder(httpcore.AsyncNetworkBackend):
    def __init__(self) -> None:
        self.connects: list[str] = []

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,  # noqa: ASYNC109
        local_address: str | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        self.connects.append(host)
        raise httpcore.ConnectError("refused")

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)


def _deliver(policy: UrlPolicy, answers: list[list[str]]) -> tuple[list[DeliveryError], list[str]]:
    pending = iter(answers)
    lookups: list[str] = []

    async def resolver(host: str, port: int) -> list[str]:
        lookups.append(host)
        return next(pending)

    backend = Recorder()
    transport = WebhookTransport(policy, resolver=resolver, network_backend=backend)

    async def run() -> list[DeliveryError]:
        results = [await transport.deliver(URL, b"{}", {}) for _ in answers]
        return [result.error for result in results if result.error is not None]

    errors = asyncio.run(run())
    assert len(lookups) == len(answers)
    return errors, backend.connects


@pytest.mark.case("SEC-03", "SEC-04")
@given(POLICIES, st.lists(addresses, min_size=1, max_size=5))
def test_connects_only_if_every_address_is_public(policy: UrlPolicy, answer: list[str]) -> None:
    errors, connects = _deliver(policy, [answer])
    public = all(is_public_address(ipaddress.ip_address(a)) for a in answer)
    if public:
        assert errors == [DeliveryError.NETWORK_ERROR]
        unique = dict.fromkeys(ipaddress.ip_address(a) for a in answer)
        assert [ipaddress.ip_address(c) for c in connects] == list(unique)
    else:
        assert errors == [DeliveryError.DESTINATION_FORBIDDEN]
        assert connects == []


@pytest.mark.case("SEC-04")
@given(POLICIES, st.lists(st.lists(addresses, min_size=1, max_size=3), min_size=2, max_size=4))
def test_every_attempt_connects_only_to_its_own_checked_answer(
    policy: UrlPolicy, answers: list[list[str]]
) -> None:
    _, connects = _deliver(policy, answers)
    expected = [
        address
        for answer in answers
        if all(is_public_address(ipaddress.ip_address(a)) for a in answer)
        for address in dict.fromkeys(ipaddress.ip_address(a) for a in answer)
    ]
    assert [ipaddress.ip_address(c) for c in connects] == expected
