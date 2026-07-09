import hashlib
import logging
import os
import secrets

from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

logger = logging.getLogger(__name__)
bearer_scheme = HTTPBearer()


def _load_valid_tokens() -> set:
    """
    Reads pre-shared API tokens from the API_TOKENS env var (comma-separated,
    one per user/tenant). If none are configured, generates a random token
    for this process and logs it once, so there is never a hardcoded,
    source-controlled credential shared across every deployment.
    """
    env_tokens = os.getenv("API_TOKENS", "")
    tokens = {t.strip() for t in env_tokens.split(",") if t.strip()}
    if not tokens:
        generated = secrets.token_urlsafe(32)
        tokens = {generated}
        logger.warning(
            "No API_TOKENS configured. Generated a temporary token for this "
            "process (will change on restart): %s. Set API_TOKENS to a "
            "comma-separated list of secrets for stable, per-user auth.",
            generated,
        )
    return tokens


VALID_TOKENS = _load_valid_tokens()


async def get_current_user(credentials: HTTPAuthorizationCredentials = Depends(bearer_scheme)):
    token = credentials.credentials
    if not any(secrets.compare_digest(token, valid) for valid in VALID_TOKENS):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid authentication credentials",
        )
    # Each distinct token maps to its own stable tenant_id, so callers
    # authenticated with different tokens never see each other's tables or
    # session history.
    tenant_id = hashlib.sha256(token.encode()).hexdigest()[:16]
    return {"tenant_id": tenant_id}
