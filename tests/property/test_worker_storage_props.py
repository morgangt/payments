"""Worker storage error vocabulary: any SQLSTATE maps by its class alone, as in the API."""

from __future__ import annotations

import re

import pytest
from hypothesis import given
from hypothesis import strategies as st
from sqlalchemy import exc as sa_exc

from payments.application.ports import StorageConflict, StorageError, StorageUnavailable
from payments.db.repo import classify
from payments.db.worker_storage import translate_error
from tests.storage_support import wrapped

pytestmark = pytest.mark.property


@given(
    st.text(alphabet="0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ", min_size=5, max_size=5),
    st.sampled_from([sa_exc.OperationalError, sa_exc.DatabaseError, sa_exc.IntegrityError]),
)
def test_every_sqlstate_maps_by_class_only(state: str, kind: type[sa_exc.DBAPIError]) -> None:
    error = translate_error(wrapped(kind, state))
    assert re.fullmatch(r"[A-Za-z0-9_.:-]{1,64}", str(error))
    retry = state[:2] in {"08", "28", "40", "53", "57"} or state in {
        "55P03",
        "55006",
        "25006",
        "25P03",
        "25P04",
        "3D000",
        "58000",
        "58030",
    }
    if retry:
        assert isinstance(error, StorageUnavailable)
    elif state[:2] in {"22", "23"}:
        assert isinstance(error, StorageConflict)
    else:
        assert type(error) is StorageError


@given(
    st.text(alphabet="0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ", min_size=5, max_size=5),
    st.sampled_from([sa_exc.OperationalError, sa_exc.DatabaseError, sa_exc.InternalError]),
)
def test_worker_retries_exactly_what_the_api_answers_with_503(
    state: str, kind: type[sa_exc.DBAPIError]
) -> None:
    # One list of transient SQLSTATEs: RETRY in the worker (§6.1) is 503 in the API (§3.5).
    error = wrapped(kind, state)
    api_transient, api_code = classify(error)
    worker = translate_error(error)
    assert isinstance(worker, StorageUnavailable) is api_transient
    if api_transient:
        assert str(worker) == api_code
