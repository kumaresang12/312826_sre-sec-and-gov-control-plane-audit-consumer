"""
Tests for data.githubAuth — GitHub authentication strategies.

Covers:
  - PatAuth (PAT from constructor / config / missing)
  - GitHubAppAuth (cached token / expired token / _mint_token happy + error paths)
  - GitHubAppAuth._resolve_private_key (all four resolution paths)
  - auto_auth factory (pat / github_app dispatch)
  - _github_config_int (valid / invalid / min / max enforcement)
  - _required_github_config (present / absent)

Target coverage: >= 80 %
"""
from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, mock_open, patch

import pytest

from data.githubAuth import (
    GitHubAppAuth,
    GitHubAuthError,
    PatAuth,
    _github_config_int,
    _github_config_value,
    _required_github_config,
    auto_auth,
)


# ── Helpers ───────────────────────────────────────────────────────────────────

def _patch_config(github: dict | None = None):
    """Context-manager: patch data.githubAuth.get_config to return *github* under key 'github'."""
    cfg = {"github": github or {}}
    return patch("data.githubAuth.get_config", return_value=cfg)


def _future_expiry(minutes: int = 60) -> datetime:
    return datetime.now(timezone.utc) + timedelta(minutes=minutes)


def _past_expiry(minutes: int = 5) -> datetime:
    return datetime.now(timezone.utc) - timedelta(minutes=minutes)


# ═══════════════════════════════════════════════════════════════════════════
# PatAuth
# ═══════════════════════════════════════════════════════════════════════════

class TestPatAuth:
    def test_returns_pat_supplied_in_constructor(self):
        auth = PatAuth(pat="ghp_static_token")
        with _patch_config():
            assert auth.get_token() == "ghp_static_token"

    def test_reads_pat_from_config_when_not_in_constructor(self):
        auth = PatAuth()
        with _patch_config({"pat": "ghp_from_config"}):
            assert auth.get_token() == "ghp_from_config"

    def test_raises_when_pat_is_missing_everywhere(self):
        auth = PatAuth()
        with _patch_config({"pat": ""}):
            with pytest.raises(GitHubAuthError, match="GITHUB_PAT"):
                auth.get_token()

    def test_constructor_pat_takes_precedence_over_config(self):
        auth = PatAuth(pat="ghp_explicit")
        with _patch_config({"pat": "ghp_config_value"}):
            assert auth.get_token() == "ghp_explicit"


# ═══════════════════════════════════════════════════════════════════════════
# GitHubAppAuth — get_token (caching logic)
# ═══════════════════════════════════════════════════════════════════════════

class TestGitHubAppAuthCaching:
    def test_returns_cached_token_when_not_expired(self):
        auth = GitHubAppAuth()
        auth._token = "cached_token"
        auth._token_expires_at = _future_expiry(30)

        with patch.object(auth, "_mint_token") as mock_mint:
            token = auth.get_token()

        assert token == "cached_token"
        mock_mint.assert_not_called()

    def test_mints_new_token_when_cache_is_empty(self):
        auth = GitHubAppAuth()
        # _token and _token_expires_at are both None

        with patch.object(auth, "_mint_token", return_value="new_token") as mock_mint:
            token = auth.get_token()

        assert token == "new_token"
        mock_mint.assert_called_once()

    def test_mints_new_token_when_cached_token_is_expired(self):
        auth = GitHubAppAuth()
        auth._token = "old_token"
        auth._token_expires_at = _past_expiry(1)

        with patch.object(auth, "_mint_token", return_value="refreshed_token"):
            token = auth.get_token()

        assert token == "refreshed_token"


# ═══════════════════════════════════════════════════════════════════════════
# GitHubAppAuth — _mint_token
# ═══════════════════════════════════════════════════════════════════════════

class TestGitHubAppAuthMintToken:
    def test_raises_when_pyjwt_not_installed(self):
        auth = GitHubAppAuth(app_id="1", installation_id="2", private_key="key")
        with patch.dict("sys.modules", {"jwt": None}):
            with pytest.raises(GitHubAuthError, match="PyJWT"):
                auth._mint_token()

    def test_raises_on_http_error(self):
        auth = GitHubAppAuth(
            app_id="123",
            installation_id="456",
            private_key="-----BEGIN RSA PRIVATE KEY-----\nfake",
        )
        import httpx

        mock_jwt = MagicMock()
        mock_jwt.encode.return_value = "fake.jwt"

        with _patch_config({"apiUrl": "", "appJwtLifetimeSeconds": "540", "appTokenRefreshSkewMinutes": "5"}):
            with patch.dict("sys.modules", {"jwt": mock_jwt}):
                with patch("data.githubAuth.httpx.post", side_effect=httpx.HTTPError("timeout")):
                    with pytest.raises(GitHubAuthError, match="Failed to mint"):
                        auth._mint_token()

    def test_successful_mint_sets_token_and_expiry(self):
        auth = GitHubAppAuth(
            app_id="123",
            installation_id="456",
            private_key="-----BEGIN RSA PRIVATE KEY-----\nfake",
        )
        mock_jwt = MagicMock()
        mock_jwt.encode.return_value = "signed.jwt"

        mock_response = MagicMock()
        mock_response.json.return_value = {
            "token": "ghs_installation_token",
            "expires_at": "2099-12-31T23:59:59Z",
        }

        with _patch_config({"apiUrl": "", "appJwtLifetimeSeconds": "540", "appTokenRefreshSkewMinutes": "5"}):
            with patch.dict("sys.modules", {"jwt": mock_jwt}):
                with patch("data.githubAuth.httpx.post", return_value=mock_response):
                    token = auth._mint_token()

        assert token == "ghs_installation_token"
        assert auth._token == "ghs_installation_token"
        assert auth._token_expires_at is not None

    def test_raises_when_app_id_missing_from_config(self):
        auth = GitHubAppAuth(private_key="key")  # no app_id, no installation_id
        mock_jwt = MagicMock()

        with _patch_config({"appId": "", "appInstallationId": ""}):
            with patch.dict("sys.modules", {"jwt": mock_jwt}):
                with pytest.raises(GitHubAuthError, match="GITHUB_APP_ID"):
                    auth._mint_token()


# ═══════════════════════════════════════════════════════════════════════════
# GitHubAppAuth — _resolve_private_key
# ═══════════════════════════════════════════════════════════════════════════

class TestResolvePrivateKey:
    def test_returns_key_from_constructor_with_newline_unescaping(self):
        auth = GitHubAppAuth(private_key="line1\\nline2")
        key = auth._resolve_private_key()
        assert key == "line1\nline2"

    def test_reads_key_from_constructor_path(self):
        auth = GitHubAppAuth(private_key_path="/fake/key.pem")
        with patch("data.githubAuth.Path.read_text", return_value="pem_content"):
            key = auth._resolve_private_key()
        assert key == "pem_content"

    def test_reads_key_path_from_config(self):
        auth = GitHubAppAuth()
        with _patch_config({"appPrivateKeyPath": "/cfg/key.pem", "appPrivateKey": ""}):
            with patch("data.githubAuth.Path.read_text", return_value="from_cfg_path"):
                key = auth._resolve_private_key()
        assert key == "from_cfg_path"

    def test_reads_inline_key_from_config(self):
        auth = GitHubAppAuth()
        with _patch_config({"appPrivateKeyPath": "", "appPrivateKey": "inline\\nkey"}):
            key = auth._resolve_private_key()
        assert key == "inline\nkey"

    def test_raises_when_no_key_available(self):
        auth = GitHubAppAuth()
        with _patch_config({"appPrivateKeyPath": "", "appPrivateKey": ""}):
            with pytest.raises(GitHubAuthError, match="GITHUB_APP_PRIVATE_KEY"):
                auth._resolve_private_key()


# ═══════════════════════════════════════════════════════════════════════════
# auto_auth factory
# ═══════════════════════════════════════════════════════════════════════════

class TestAutoAuth:
    def test_returns_pat_auth_by_default(self):
        with _patch_config({"authMethod": ""}):
            result = auto_auth()
        assert isinstance(result, PatAuth)

    def test_returns_pat_auth_for_pat_method(self):
        with _patch_config({"authMethod": "pat"}):
            result = auto_auth()
        assert isinstance(result, PatAuth)

    def test_returns_github_app_auth_for_github_app_method(self):
        with _patch_config({"authMethod": "github_app"}):
            result = auto_auth()
        assert isinstance(result, GitHubAppAuth)

    def test_auth_method_is_case_insensitive(self):
        with _patch_config({"authMethod": "PAT"}):
            result = auto_auth()
        assert isinstance(result, PatAuth)


# ═══════════════════════════════════════════════════════════════════════════
# _github_config_value
# ═══════════════════════════════════════════════════════════════════════════

class TestGithubConfigValue:
    def test_returns_stripped_string_value(self):
        with _patch_config({"pat": "  ghp_token  "}):
            assert _github_config_value("pat") == "ghp_token"

    def test_returns_empty_string_for_missing_key(self):
        with _patch_config({}):
            assert _github_config_value("nonexistent") == ""


# ═══════════════════════════════════════════════════════════════════════════
# _required_github_config
# ═══════════════════════════════════════════════════════════════════════════

class TestRequiredGithubConfig:
    def test_returns_value_when_present(self):
        with _patch_config({"appId": "42"}):
            assert _required_github_config("appId", "GITHUB_APP_ID") == "42"

    def test_raises_when_value_is_empty(self):
        with _patch_config({"appId": ""}):
            with pytest.raises(GitHubAuthError, match="GITHUB_APP_ID"):
                _required_github_config("appId", "GITHUB_APP_ID")


# ═══════════════════════════════════════════════════════════════════════════
# _github_config_int
# ═══════════════════════════════════════════════════════════════════════════

class TestGithubConfigInt:
    def test_returns_valid_integer(self):
        with _patch_config({"appJwtLifetimeSeconds": "300"}):
            assert _github_config_int("appJwtLifetimeSeconds", "ENV", default=540) == 300

    def test_uses_default_when_value_is_empty(self):
        with _patch_config({}):
            assert _github_config_int("appJwtLifetimeSeconds", "ENV", default=540) == 540

    def test_raises_on_non_integer_string(self):
        with _patch_config({"appJwtLifetimeSeconds": "not_a_number"}):
            with pytest.raises(GitHubAuthError, match="must be an integer"):
                _github_config_int("appJwtLifetimeSeconds", "ENV", default=540)

    def test_raises_when_value_below_min(self):
        with _patch_config({"appJwtLifetimeSeconds": "0"}):
            with pytest.raises(GitHubAuthError, match=">= 1"):
                _github_config_int("appJwtLifetimeSeconds", "ENV", default=540, min_value=1)

    def test_raises_when_value_above_max(self):
        with _patch_config({"appJwtLifetimeSeconds": "700"}):
            with pytest.raises(GitHubAuthError, match="<= 600"):
                _github_config_int("appJwtLifetimeSeconds", "ENV", default=540, max_value=600)

    def test_accepts_value_at_min_boundary(self):
        with _patch_config({"appJwtLifetimeSeconds": "1"}):
            assert _github_config_int("appJwtLifetimeSeconds", "ENV", default=540, min_value=1) == 1

    def test_accepts_value_at_max_boundary(self):
        with _patch_config({"appJwtLifetimeSeconds": "600"}):
            assert _github_config_int("appJwtLifetimeSeconds", "ENV", default=540, max_value=600) == 600
