from __future__ import annotations

import pytest

from payments.adapters.urlpolicy import (
    DestinationForbidden,
    PolicyConfigError,
    UrlPolicy,
    is_public_address,
)
from payments.domain.constants import MOCK_WEBHOOK_URL, AppEnv, WebhookUrlPolicy

pytestmark = pytest.mark.unit

ALLOWED = "https://hooks.example.com/payments"
ANY = UrlPolicy(WebhookUrlPolicy.ANY_PUBLIC, AppEnv.LOCAL)
ANY_TEST = UrlPolicy(WebhookUrlPolicy.ANY_PUBLIC, AppEnv.TEST)
STRICT = UrlPolicy(WebhookUrlPolicy.ALLOWLIST, AppEnv.PRODUCTION, [ALLOWED])
BOTH = pytest.mark.parametrize("policy", [ANY, STRICT], ids=["any_public", "allowlist"])


def _reason(policy: UrlPolicy, url: str) -> str:
    with pytest.raises(DestinationForbidden) as exc:
        policy.check_syntax(url)
    return exc.value.reason


@pytest.mark.case("SEC-01")
def test_allowlist_accepts_exact_url_only() -> None:
    dest = STRICT.check_syntax(ALLOWED)
    assert (dest.scheme, dest.host, dest.port, dest.is_mock) == (
        "https",
        "hooks.example.com",
        443,
        False,
    )


@pytest.mark.case("SEC-01")
@pytest.mark.parametrize(
    "url",
    [
        "https://other.example.com/payments",
        "https://evil.hooks.example.com/payments",
        "https://hooks.example.com:8443/payments",
        "https://hooks.example.com:443/payments",
        "https://hooks.example.com/payments?x=1",
        "https://hooks.example.com/payments/",
        "https://hooks.example.com/Payments",
        "http://hooks.example.com/payments",
        "https://HOOKS.example.com/payments",
        MOCK_WEBHOOK_URL,
    ],
)
def test_allowlist_rejects_everything_else(url: str) -> None:
    assert _reason(STRICT, url) == "not_in_allowlist"


@pytest.mark.case("SEC-01")
@pytest.mark.parametrize(
    ("url", "reason"),
    [
        ("https://user:pw@hooks.example.com/payments", "userinfo_not_allowed"),
        ("https://user@hooks.example.com/payments", "userinfo_not_allowed"),
        ("https://hooks.example.com/payments#frag", "fragment_not_allowed"),
    ],
)
def test_allowlist_rejects_userinfo_and_fragment(url: str, reason: str) -> None:
    assert _reason(STRICT, url) == reason


@pytest.mark.case("SEC-02")
@BOTH
@pytest.mark.parametrize(
    ("url", "reason"),
    [
        ("https://hooks.example.com/pay\nments", "invalid_characters"),
        ("https://hooks.example.com/pay\tments", "invalid_characters"),
        ("https://hooks.example.com/pay ments", "invalid_characters"),
        ("https://hooks.example.com/\x00", "invalid_characters"),
        ("https://hooks.example.com/\x7f", "invalid_characters"),
        ("https://hooks.example.com\\@evil.com/", "invalid_characters"),
        ("https:\\\\hooks.example.com/payments", "invalid_characters"),
        ("https://hооks.example.com/payments", "invalid_characters"),
        ("https://hooks%2eexample.com/payments", "ambiguous_host"),
        ("https://127.0.0.1%2f@evil.com/", "userinfo_not_allowed"),
        ("http://0x7f000001/", "ambiguous_host"),
        ("http://2130706433/", "ambiguous_host"),
        ("http://0177.0.0.1/", "ambiguous_host"),
        ("http://127.1/", "ambiguous_host"),
        ("http://example.com./", "invalid_host"),
        ("http://-bad.example.com/", "invalid_host"),
        ("http://exa_mple.com/", "invalid_host"),
        ("http:///path", "invalid_host"),
        ("http://", "invalid_host"),
        ("HTTP://example.com/", "invalid_scheme"),
        ("ftp://example.com/", "invalid_scheme"),
        ("javascript:alert(1)", "invalid_scheme"),
        ("//example.com/", "invalid_scheme"),
        ("file:///etc/passwd", "invalid_scheme"),
        ("http://example.com:0/", "invalid_port"),
        ("http://example.com:65536/", "invalid_port"),
        ("http://example.com:+80/", "invalid_port"),
        ("http://example.com:/", "invalid_port"),
        ("http://example.com:80:80/", "invalid_host"),
        ("http://[::1/", "invalid_host"),
        ("http://[::1]x/", "invalid_host"),
        ("http://[zz::1]/", "invalid_host"),
        ("http://[fe80::1%25eth0]/", "ambiguous_host"),
        ("", "invalid_url"),
        ("https://e.com/" + "a" * 2048, "invalid_url"),
    ],
)
def test_syntax_rejected_before_any_network(policy: UrlPolicy, url: str, reason: str) -> None:
    expected = reason
    # In allowlist mode the URL might also fail the list check after passing syntax.
    got = _reason(policy, url)
    assert got == expected or (policy is STRICT and got == "not_in_allowlist")


@pytest.mark.case("SEC-10")
@pytest.mark.parametrize(
    "url",
    [
        "http://example.com/hook",
        "https://example.com/hook?token=abc&x=1",
        "https://webhook.site/0b9d7c2e-1111-4a2b-8c3d-123456789abc",
        "http://8.8.8.8:8080/x",
        "https://[2606:4700:4700::1111]/x",
        "https://Example.COM/Path",
        "https://e.com/" + "a" * (2048 - len("https://e.com/")),
    ],
)
def test_any_public_accepts_public_http_and_https(url: str) -> None:
    dest = ANY.check_syntax(url)
    assert dest.url == url
    assert not dest.is_mock


@pytest.mark.case("SEC-03")
@BOTH
@pytest.mark.parametrize(
    "address",
    [
        "127.0.0.1",
        "127.255.255.254",
        "10.0.0.1",
        "172.16.0.1",
        "192.168.1.1",
        "169.254.169.254",
        "100.64.0.1",
        "100.100.100.200",
        "0.0.0.0",
        "255.255.255.255",
        "224.0.0.1",
        "240.0.0.1",
        "192.0.0.1",
        "198.18.0.1",
        "192.0.2.1",
        "::1",
        "::",
        "fe80::1",
        "fc00::1",
        "fd00:ec2::254",
        "ff02::1",
        "fec0::1",
        "::ffff:127.0.0.1",
        "::ffff:8.8.8.8",
        "::ffff:169.254.169.254",
        "64:ff9b::a00:1",
        "2002:7f00:1::1",
        "2001:0:4136:e378:8000:63bf:3fff:fdd2",
        "::127.0.0.1",
        "2001:db8::1",
    ],
)
def test_forbidden_addresses_from_dns(policy: UrlPolicy, address: str) -> None:
    dest = policy.check_syntax(ALLOWED if policy is STRICT else "https://example.com/x")
    with pytest.raises(DestinationForbidden) as exc:
        policy.check_addresses(dest, [address])
    assert exc.value.reason == "address_forbidden"
    # mixed answer: one bad address poisons the whole set (I10)
    with pytest.raises(DestinationForbidden):
        policy.check_addresses(dest, ["93.184.215.14", address])


@pytest.mark.case("SEC-03")
@pytest.mark.parametrize(
    "url",
    [
        "http://127.0.0.1/",
        "http://10.0.0.1:8080/x",
        "http://169.254.169.254/latest/meta-data",
        "http://[::1]/",
        "http://[::ffff:7f00:1]/",
        "http://0.0.0.0/",
    ],
)
def test_literal_private_ip_rejected_at_creation(url: str) -> None:
    assert _reason(ANY, url) == "address_forbidden"


@pytest.mark.case("SEC-10")
def test_public_dns_answer_is_accepted() -> None:
    dest = ANY.check_syntax("https://example.com/hook")
    resolved = ANY.check_addresses(
        dest, ["93.184.215.14", "2606:2800:21f:cb07:6820:80da:af6b:8b2c"]
    )
    assert [str(a) for a in resolved] == ["93.184.215.14", "2606:2800:21f:cb07:6820:80da:af6b:8b2c"]


def test_empty_or_garbage_dns_answer_is_forbidden() -> None:
    dest = ANY.check_syntax("https://example.com/hook")
    with pytest.raises(DestinationForbidden, match="no_address"):
        ANY.check_addresses(dest, [])
    with pytest.raises(DestinationForbidden, match="invalid_address"):
        ANY.check_addresses(dest, ["not-an-ip"])


@pytest.mark.case("SEC-07")
@pytest.mark.parametrize("policy", [ANY, ANY_TEST])
def test_mock_exception_exact_url_in_local_and_test(policy: UrlPolicy) -> None:
    dest = policy.check_syntax(MOCK_WEBHOOK_URL)
    assert dest.is_mock
    # private address of the compose network is allowed only for the exact mock URL
    assert policy.check_addresses(dest, ["172.18.0.5"])


@pytest.mark.case("SEC-07")
@pytest.mark.parametrize(
    "url",
    [
        "http://webhook-mock:8081/hooks/payments",
        "http://webhook-mock:8080/hooks/payment",
        "http://webhook-mock:8080/hooks/payments/",
        "http://webhook-mock:8080/hooks/payments?x=1",
        "https://webhook-mock:8080/hooks/payments",
        "http://webhook-mock/hooks/payments",
        "http://WEBHOOK-MOCK:8080/hooks/payments",
        "http://webhook-mock:8080/internal/events/1",
    ],
)
def test_mock_exception_does_not_extend_to_neighbours(url: str) -> None:
    dest = ANY.check_syntax(url)
    assert not dest.is_mock
    with pytest.raises(DestinationForbidden):
        ANY.check_addresses(dest, ["172.18.0.5"])


@pytest.mark.case("SEC-07")
def test_mock_exception_never_in_production() -> None:
    assert _reason(STRICT, MOCK_WEBHOOK_URL) == "not_in_allowlist"
    assert not STRICT.mock_exception_applies(MOCK_WEBHOOK_URL)
    with pytest.raises(PolicyConfigError, match="mock"):
        UrlPolicy(WebhookUrlPolicy.ALLOWLIST, AppEnv.PRODUCTION, [ALLOWED, MOCK_WEBHOOK_URL])


@pytest.mark.case("SEC-10")
def test_production_with_any_public_does_not_start() -> None:
    with pytest.raises(PolicyConfigError, match="production"):
        UrlPolicy(WebhookUrlPolicy.ANY_PUBLIC, AppEnv.PRODUCTION)


@pytest.mark.parametrize(
    "entries",
    [
        [],
        ["http://hooks.example.com/payments"],
        ["https://hooks.example.com:8443/payments"],
        ["https://hooks.example.com/payments?x=1"],
        ["https://hooks.example.com"],
        ["https://10.0.0.1/payments"],
        ["https://user@hooks.example.com/payments"],
        ["not a url"],
    ],
)
def test_bad_allowlist_entries_block_startup(entries: list[str]) -> None:
    with pytest.raises(PolicyConfigError):
        UrlPolicy(WebhookUrlPolicy.ALLOWLIST, AppEnv.PRODUCTION, entries)


def test_allowlist_entry_with_public_ip_literal_is_accepted() -> None:
    policy = UrlPolicy(WebhookUrlPolicy.ALLOWLIST, AppEnv.PRODUCTION, ["https://8.8.8.8/x"])
    assert policy.check_syntax("https://8.8.8.8/x").ip_literal is not None


@pytest.mark.parametrize("address", ["8.8.8.8", "1.1.1.1", "2606:4700:4700::1111"])
def test_public_addresses(address: str) -> None:
    import ipaddress

    assert is_public_address(ipaddress.ip_address(address))


@pytest.mark.case("SEC-02")
@pytest.mark.parametrize("netloc", ["[::1", "[::1]x"])
def test_bracketed_netloc_is_validated_even_if_urlsplit_accepts(netloc: str) -> None:
    from payments.adapters.urlpolicy import _parse_host, _split_netloc

    def check() -> None:
        host, _port = _split_netloc(netloc)
        _parse_host(host)

    with pytest.raises(DestinationForbidden):
        check()
    with pytest.raises(DestinationForbidden, match="invalid_host"):
        _parse_host("[zz::1]")
