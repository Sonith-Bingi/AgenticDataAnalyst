import asyncio

import pytest
from fastapi import HTTPException
from fastapi.security import HTTPAuthorizationCredentials


def _creds(token):
    return HTTPAuthorizationCredentials(scheme="Bearer", credentials=token)


def test_valid_token_resolves_to_a_tenant_id():
    from api.auth import get_current_user

    result = asyncio.run(get_current_user(_creds("test-token")))
    assert "tenant_id" in result
    assert len(result["tenant_id"]) == 16  # sha256 truncated to 16 hex chars


def test_invalid_token_rejected():
    from api.auth import get_current_user

    with pytest.raises(HTTPException) as exc_info:
        asyncio.run(get_current_user(_creds("not-a-real-token")))
    assert exc_info.value.status_code == 401


def test_distinct_tokens_map_to_distinct_tenant_ids():
    from api.auth import get_current_user

    result_a = asyncio.run(get_current_user(_creds("test-token")))
    result_b = asyncio.run(get_current_user(_creds("test-token-2")))
    assert result_a["tenant_id"] != result_b["tenant_id"]


def test_same_token_always_maps_to_same_tenant_id():
    from api.auth import get_current_user

    first = asyncio.run(get_current_user(_creds("test-token")))
    second = asyncio.run(get_current_user(_creds("test-token")))
    assert first["tenant_id"] == second["tenant_id"]


def test_no_hardcoded_default_token(monkeypatch):
    """The old codebase accepted a literal "secret-token" for every
    deployment; the current one must not."""
    monkeypatch.delenv("API_TOKENS", raising=False)
    import importlib
    import api.auth as auth_module
    importlib.reload(auth_module)

    with pytest.raises(HTTPException):
        asyncio.run(auth_module.get_current_user(_creds("secret-token")))
