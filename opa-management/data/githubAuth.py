"""
Concrete GitHub authentication strategies for opa-management-consumer.

Two implementations are provided:

- ``PatAuth``       — static Personal Access Token read from env or supplied directly.
- ``GitHubAppAuth`` — GitHub App installation token minted via JWT and cached until
                      N minutes before expiry (configurable in ``config.config``).

Use ``auto_auth()`` to select the right strategy automatically based on the
configured GitHub auth values.
"""
from __future__ import annotations

import logging
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx

from config.config import get_config

logger = logging.getLogger(__name__)


class GitHubAuthError(Exception):
    """Raised when GitHub authentication fails or is misconfigured."""


class PatAuth:
    """Authenticates using a Personal Access Token.

    If ``pat`` is supplied at construction time it is used directly.
    Otherwise ``get_token()`` reads PAT from centralized config on
    every call, so token rotation (e.g. in tests) works without restarting.
    """

    def __init__(self, pat: str | None = None) -> None:
        self._pat = pat

    def get_token(self) -> str:
        token = self._pat or _github_config_value("pat")
        if not token:
            raise GitHubAuthError(
                "GITHUB_PAT is not configured (config['github']['pat'])."
            )
        return token


class GitHubAppAuth:
    """Authenticates as a GitHub App installation, caching the token.

    The installation token is valid for one hour.  A fresh token is minted
    automatically when the cached token is within configured skew minutes of expiry.

    Required config values (or supply via constructor):
        GITHUB_APP_ID
        GITHUB_APP_INSTALLATION_ID
        GITHUB_APP_PRIVATE_KEY       (PEM string; ``\\n`` escaped newlines are unescaped)
        or
        GITHUB_APP_PRIVATE_KEY_PATH  (path to a PEM file on disk)
    """

    def __init__(
        self,
        app_id: str | None = None,
        installation_id: str | None = None,
        private_key: str | None = None,
        private_key_path: str | None = None,
    ) -> None:
        self._app_id = app_id
        self._installation_id = installation_id
        self._private_key = private_key
        self._private_key_path = private_key_path

        self._token: str | None = None
        self._token_expires_at: datetime | None = None

    def get_token(self) -> str:
        now = datetime.now(timezone.utc)
        if self._token and self._token_expires_at and now < self._token_expires_at:
            return self._token
        return self._mint_token()

    def _mint_token(self) -> str:
        try:
            import jwt
        except ImportError as exc:
            raise GitHubAuthError(
                "PyJWT[crypto] is required for GitHub App authentication."
            ) from exc

        app_id = self._app_id or _required_github_config("appId", "GITHUB_APP_ID")
        installation_id = self._installation_id or _required_github_config(
            "appInstallationId", "GITHUB_APP_INSTALLATION_ID"
        )
        private_key = self._resolve_private_key()

        issued_at = int(time.time()) - 60
        app_jwt = jwt.encode(
            {
                "iat": issued_at,
                "exp": issued_at + _github_config_int(
                    "appJwtLifetimeSeconds",
                    "GITHUB_APP_JWT_LIFETIME_SECONDS",
                    default=540,
                    min_value=1,
                    max_value=600,
                ),
                "iss": app_id,
            },
            private_key,
            algorithm="RS256",
        )

        api_url = _github_config_value("apiUrl") or "https://api.github.com"
        try:
            response = httpx.post(
                f"{api_url}/app/installations/{installation_id}/access_tokens",
                headers={
                    "Authorization": f"Bearer {app_jwt}",
                    "Accept": "application/vnd.github+json",
                    "X-GitHub-Api-Version": "2022-11-28",
                },
                timeout=30,
            )
            response.raise_for_status()
        except httpx.HTTPError as exc:
            raise GitHubAuthError(
                f"Failed to mint GitHub App installation token: {exc}"
            ) from exc

        payload = response.json()
        self._token = payload["token"]
        expires_at = datetime.fromisoformat(payload["expires_at"].replace("Z", "+00:00"))
        self._token_expires_at = expires_at - timedelta(
            minutes=_github_config_int(
                "appTokenRefreshSkewMinutes",
                "GITHUB_APP_TOKEN_REFRESH_SKEW_MINUTES",
                default=5,
                min_value=0,
            )
        )
        logger.debug(
            "GitHubAppAuth: minted new installation token, expires ~%s",
            self._token_expires_at,
        )
        return self._token  # type: ignore[return-value]

    def _resolve_private_key(self) -> str:
        if self._private_key:
            return self._private_key.replace("\\n", "\n")

        path = self._private_key_path or _github_config_value("appPrivateKeyPath")
        if path:
            return Path(path).read_text(encoding="utf-8")

        raw = _github_config_value("appPrivateKey")
        if raw:
            return raw.replace("\\n", "\n")

        raise GitHubAuthError(
            "GITHUB_APP_PRIVATE_KEY or GITHUB_APP_PRIVATE_KEY_PATH is required for GitHub App auth."
        )


# ── Factory ──────────────────────────────────────────────────────────────────

def auto_auth() -> PatAuth | GitHubAppAuth:
    """Return the appropriate auth strategy based on GITHUB_AUTH_METHOD.

    Reads ``config['github']['authMethod']`` (env: ``GITHUB_AUTH_METHOD``).
    Accepted values: ``'pat'`` (default) or ``'github_app'``.
    """
    method = _github_config_value("authMethod").lower() or "pat"
    if method == "github_app":
        logger.info("auto_auth: selecting GitHubAppAuth (authMethod=github_app)")
        return GitHubAppAuth()

    logger.info("auto_auth: selecting PatAuth (authMethod=%s)", method)
    return PatAuth()


# ── Config helpers ────────────────────────────────────────────────────────────

def _github_config_value(key: str) -> str:
    return str(get_config().get("github", {}).get(key, "")).strip()


def _required_github_config(key: str, env_name: str) -> str:
    value = _github_config_value(key)
    if not value:
        raise GitHubAuthError(
            f"{env_name} is required for GitHub App auth (config['github']['{key}'])."
        )
    return value


def _github_config_int(
    key: str,
    env_name: str,
    *,
    default: int,
    min_value: int | None = None,
    max_value: int | None = None,
) -> int:
    raw = _github_config_value(key) or str(default)
    try:
        value = int(raw)
    except ValueError as exc:
        raise GitHubAuthError(
            f"{env_name} must be an integer (got '{raw}')."
        ) from exc

    if min_value is not None and value < min_value:
        raise GitHubAuthError(f"{env_name} must be >= {min_value}.")

    if max_value is not None and value > max_value:
        raise GitHubAuthError(f"{env_name} must be <= {max_value}.")

    return value
