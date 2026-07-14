"""
Tests for data.githubAdapter — GitHub write adapter.
"""
from unittest.mock import MagicMock, patch, PropertyMock

import pytest
from github import GithubException

from data.githubAdapter import GitHubWriteAdapter, GitHubAdapterError


# ── Helper ────────────────────────────────────────────────────────────────────

def _make_adapter(owner="Accenture-NEU", repo="312826_OPA", branch="main"):
    """Create a GitHubWriteAdapter with githubAuth.auto_auth() mocked."""
    with patch("data.githubAdapter.auto_auth") as mock_auth:
        mock_auth.return_value.get_token.return_value = "ghp_test"
        adapter = GitHubWriteAdapter(owner=owner, repo=repo, branch=branch)
    adapter._auth = MagicMock()
    adapter._auth.get_token.return_value = "ghp_test"
    return adapter


def _github_exception(status: int, data=None):
    exc = GithubException(status=status, data=data or {}, headers={})
    return exc


# ═══════════════════════════════════════════════════════════════════════════
# get_file_sha
# ═══════════════════════════════════════════════════════════════════════════

class TestGetFileSha:
    def test_returns_sha_when_file_exists(self):
        adapter = _make_adapter()
        mock_contents = MagicMock()
        mock_contents.sha = "abc123"

        with patch("data.githubAdapter.Github") as MockGithub:
            mock_repo = MagicMock()
            mock_repo.get_contents.return_value = mock_contents
            MockGithub.return_value.__enter__ = MagicMock(return_value=MagicMock(
                get_repo=MagicMock(return_value=mock_repo)
            ))
            MockGithub.return_value.__exit__ = MagicMock(return_value=False)

            sha = adapter.get_file_sha("path/to/file.json")

        assert sha == "abc123"

    def test_returns_none_on_404(self):
        adapter = _make_adapter()

        with patch("data.githubAdapter.Github") as MockGithub:
            mock_repo = MagicMock()
            mock_repo.get_contents.side_effect = _github_exception(404)
            MockGithub.return_value.__enter__ = MagicMock(return_value=MagicMock(
                get_repo=MagicMock(return_value=mock_repo)
            ))
            MockGithub.return_value.__exit__ = MagicMock(return_value=False)

            sha = adapter.get_file_sha("path/to/missing.json")

        assert sha is None

    def test_raises_on_non_404_github_error(self):
        adapter = _make_adapter()

        with patch("data.githubAdapter.Github") as MockGithub:
            mock_repo = MagicMock()
            mock_repo.get_contents.side_effect = _github_exception(500)
            MockGithub.return_value.__enter__ = MagicMock(return_value=MagicMock(
                get_repo=MagicMock(return_value=mock_repo)
            ))
            MockGithub.return_value.__exit__ = MagicMock(return_value=False)

            with pytest.raises(GitHubAdapterError, match="GitHub HTTP 500"):
                adapter.get_file_sha("path/to/file.json")

    def test_raises_on_network_error(self):
        adapter = _make_adapter()

        with patch("data.githubAdapter.Github") as MockGithub:
            mock_repo = MagicMock()
            mock_repo.get_contents.side_effect = ConnectionError("timeout")
            MockGithub.return_value.__enter__ = MagicMock(return_value=MagicMock(
                get_repo=MagicMock(return_value=mock_repo)
            ))
            MockGithub.return_value.__exit__ = MagicMock(return_value=False)

            with pytest.raises(GitHubAdapterError, match="Failed to fetch SHA"):
                adapter.get_file_sha("path/to/file.json")


# ═══════════════════════════════════════════════════════════════════════════
# create_or_update_file
# ═══════════════════════════════════════════════════════════════════════════

class TestCreateOrUpdateFile:
    def _patch_client(self, mock_repo):
        """Return a context manager patch for Github that yields mock_repo."""
        from unittest.mock import patch as _patch

        class _Ctx:
            def __enter__(self):
                return self

            def __exit__(self, *_):
                return False

            def get_repo(self, _):
                return mock_repo

        return _patch("data.githubAdapter.Github", return_value=_Ctx())

    def test_calls_create_file_when_sha_is_none(self):
        adapter = _make_adapter()
        mock_repo = MagicMock()

        with self._patch_client(mock_repo):
            adapter.create_or_update_file("f.json", {"k": "v"}, sha=None, commit_message="msg")

        mock_repo.create_file.assert_called_once()
        args, kwargs = mock_repo.create_file.call_args
        assert kwargs.get("path") == "f.json" or (args and args[0] == "f.json")
        mock_repo.update_file.assert_not_called()

    def test_calls_update_file_when_sha_provided(self):
        adapter = _make_adapter()
        mock_repo = MagicMock()

        with self._patch_client(mock_repo):
            adapter.create_or_update_file("f.json", {"k": "v"}, sha="abc", commit_message="msg")

        mock_repo.update_file.assert_called_once()
        mock_repo.create_file.assert_not_called()

    def test_retries_on_409_conflict(self):
        adapter = _make_adapter()

        # First call raises 409; second call (retry) succeeds.
        mock_repo = MagicMock()
        mock_repo.update_file.side_effect = [_github_exception(409), None]

        fresh_sha = "fresh_sha"

        with patch.object(adapter, "get_file_sha", return_value=fresh_sha):
            with self._patch_client(mock_repo):
                adapter.create_or_update_file(
                    "f.json", {"k": "v"}, sha="stale_sha", commit_message="msg"
                )

        assert mock_repo.update_file.call_count == 2
        # Second call used fresh_sha
        _, kwargs = mock_repo.update_file.call_args
        assert kwargs.get("sha") == fresh_sha or mock_repo.update_file.call_args[0][3] == fresh_sha

    def test_raises_on_non_409_github_error(self):
        adapter = _make_adapter()
        mock_repo = MagicMock()
        mock_repo.update_file.side_effect = _github_exception(422)

        with self._patch_client(mock_repo):
            with pytest.raises(GitHubAdapterError, match="GitHub HTTP 422"):
                adapter.create_or_update_file("f.json", {}, sha="sha", commit_message="msg")


# ═══════════════════════════════════════════════════════════════════════════
# delete_file
# ═══════════════════════════════════════════════════════════════════════════

class TestDeleteFile:
    def _patch_client(self, mock_repo):
        from unittest.mock import patch as _patch

        class _Ctx:
            def __enter__(self):
                return self

            def __exit__(self, *_):
                return False

            def get_repo(self, _):
                return mock_repo

        return _patch("data.githubAdapter.Github", return_value=_Ctx())

    def test_calls_delete_file(self):
        adapter = _make_adapter()
        mock_repo = MagicMock()

        with self._patch_client(mock_repo):
            adapter.delete_file("f.json", sha="sha123", commit_message="del msg")

        mock_repo.delete_file.assert_called_once()
        _, kwargs = mock_repo.delete_file.call_args
        assert kwargs.get("sha") == "sha123" or mock_repo.delete_file.call_args[0][2] == "sha123"

    def test_raises_on_github_error(self):
        adapter = _make_adapter()
        mock_repo = MagicMock()
        mock_repo.delete_file.side_effect = _github_exception(404)

        with self._patch_client(mock_repo):
            with pytest.raises(GitHubAdapterError, match="GitHub HTTP 404"):
                adapter.delete_file("f.json", sha="sha", commit_message="del")

    def test_raises_on_network_error(self):
        adapter = _make_adapter()
        mock_repo = MagicMock()
        mock_repo.delete_file.side_effect = ConnectionError("timeout")

        with self._patch_client(mock_repo):
            with pytest.raises(GitHubAdapterError, match="Failed to delete"):
                adapter.delete_file("f.json", sha="sha", commit_message="del")
