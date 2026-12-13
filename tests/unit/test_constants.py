from __future__ import annotations

import pytest

from payments.domain import constants as c

pytestmark = pytest.mark.unit


def test_policy_follows_environment() -> None:
    assert c.url_policy_for(c.AppEnv.LOCAL) is c.WebhookUrlPolicy.ANY_PUBLIC
    assert c.url_policy_for(c.AppEnv.TEST) is c.WebhookUrlPolicy.ANY_PUBLIC
    assert c.url_policy_for(c.AppEnv.PRODUCTION) is c.WebhookUrlPolicy.ALLOWLIST


def test_business_constants_match_the_spec() -> None:
    assert (c.MAX_ATTEMPTS, c.RETRY_BASE_SECONDS, c.PREFETCH, c.QUARANTINE_THRESHOLD) == (
        3,
        2,
        1,
        5,
    )
    assert c.GATEWAY_FAILURE_MODE is c.GatewayFailureMode.DECLINED
    assert c.MAX_BODY_BYTES == 16_384
    assert c.MOCK_WEBHOOK_URL == "http://webhook-mock:8080/hooks/payments"
    assert c.IDEMPOTENCY_KEY_PATTERN.fullmatch("A" * 128)
    assert not c.IDEMPOTENCY_KEY_PATTERN.fullmatch("A" * 129)
