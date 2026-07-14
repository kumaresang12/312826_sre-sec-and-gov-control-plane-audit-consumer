"""
GitHub Write Adapter.

Wraps the PyGitHub Contents API to create, update, and delete files
in a configured repository branch.  Authentication is handled by
``githubAuth.auto_auth()``.

Usage:
    adapter = GitHubWriteAdapter(owner="org", repo="my-repo", branch="dev")
    sha = adapter.get_file_sha("path/to/file.json")
    adapter.create_or_update_file("path/to/file.json", {"key": "value"}, sha=None, commit_message="add file")
    adapter.delete_file("path/to/file.json", sha=sha, commit_message="remove file")
"""
from __future__ import annotations

import json
import logging
from contextlib import contextmanager
from typing import Any, Iterator, Optional

from github import Auth, Github, GithubException

from data.githubAuth import auto_auth

logger = logging.getLogger(__name__)


class GitHubAdapterError(Exception):
    """Raised when a GitHub Contents API operation fails."""


class GitHubWriteAdapter:
    """
    Write-capable adapter for the GitHub Contents API.

    Operations:
        - ``get_file_sha(filepath)``                          → Optional[str]
        - ``create_or_update_file(filepath, content, sha, commit_message)``
        - ``delete_file(filepath, sha, commit_message)``

    OPA is the source of truth: on a 409 conflict the adapter re-fetches
    the current SHA and retries the write once, forcing the Kafka event's
    content to win.
    """

    def __init__(self, owner: str, repo: str, branch: str) -> None:
        self._owner = owner
        self._repo_name = repo
        self._branch = branch
        self._auth = auto_auth()

    # ── Public interface ─────────────────────────────────────────────────────

    def get_file_sha(self, filepath: str) -> Optional[str]:
        """Return the blob SHA of *filepath* on the configured branch.

        Returns ``None`` if the file does not exist (HTTP 404).

        Raises:
            GitHubAdapterError: On any non-404 GitHub API error or network failure.
        """
        try:
            with self._client() as client:
                repo = client.get_repo(f"{self._owner}/{self._repo_name}")
                contents = repo.get_contents(filepath, ref=self._branch)
            logger.debug("get_file_sha: '%s' → sha=%s", filepath, contents.sha)
            return contents.sha
        except GithubException as exc:
            if exc.status == 404:
                logger.debug("get_file_sha: '%s' not found on branch '%s'", filepath, self._branch)
                return None
            raise GitHubAdapterError(
                f"GitHub HTTP {exc.status} when fetching SHA for '{filepath}': {exc.data}"
            ) from exc
        except Exception as exc:
            raise GitHubAdapterError(
                f"Failed to fetch SHA for '{filepath}': {exc}"
            ) from exc

    def create_or_update_file(
        self,
        filepath: str,
        content: Any,
        sha: Optional[str],
        commit_message: str,
        *,
        _retry: bool = True,
    ) -> None:
        """Create (``sha=None``) or update (``sha=<blob_sha>``) a file.

        The *content* value is serialised to JSON (pretty-printed) before
        being written.

        On a 409 conflict — which signals a concurrent write — the current
        SHA is re-fetched from GitHub and the write is retried once.  OPA
        is the source of truth, so the Kafka event's content always wins.

        Args:
            filepath:       Path relative to the repository root.
            content:        Python object to serialise as JSON.
            sha:            Existing blob SHA for updates; ``None`` for creates.
            commit_message: Git commit message.

        Raises:
            GitHubAdapterError: On API error or network failure.
        """
        serialized = json.dumps(content, indent=2)
        try:
            with self._client() as client:
                repo = client.get_repo(f"{self._owner}/{self._repo_name}")
                if sha is None:
                    repo.create_file(
                        path=filepath,
                        message=commit_message,
                        content=serialized,
                        branch=self._branch,
                    )
                    logger.info("Created '%s' on branch '%s'", filepath, self._branch)
                else:
                    repo.update_file(
                        path=filepath,
                        message=commit_message,
                        content=serialized,
                        sha=sha,
                        branch=self._branch,
                    )
                    logger.info("Updated '%s' on branch '%s'", filepath, self._branch)
        except GithubException as exc:
            if exc.status == 409 and _retry:
                logger.warning(
                    "409 Conflict on '%s' — re-fetching SHA and forcing overwrite "
                    "(OPA is source of truth).",
                    filepath,
                )
                fresh_sha = self.get_file_sha(filepath)
                self.create_or_update_file(
                    filepath,
                    content,
                    fresh_sha,
                    commit_message,
                    _retry=False,
                )
                return
            raise GitHubAdapterError(
                f"GitHub HTTP {exc.status} writing '{filepath}': {exc.data}"
            ) from exc
        except Exception as exc:
            raise GitHubAdapterError(f"Failed to write '{filepath}': {exc}") from exc

    def delete_file(self, filepath: str, sha: str, commit_message: str) -> None:
        """Delete *filepath* from the configured branch.

        Args:
            filepath:       Path relative to the repository root.
            sha:            Current blob SHA (required by the GitHub Contents API).
            commit_message: Git commit message.

        Raises:
            GitHubAdapterError: On API error or network failure.
        """
        try:
            with self._client() as client:
                repo = client.get_repo(f"{self._owner}/{self._repo_name}")
                repo.delete_file(
                    path=filepath,
                    message=commit_message,
                    sha=sha,
                    branch=self._branch,
                )
            logger.info("Deleted '%s' on branch '%s'", filepath, self._branch)
        except GithubException as exc:
            raise GitHubAdapterError(
                f"GitHub HTTP {exc.status} deleting '{filepath}': {exc.data}"
            ) from exc
        except Exception as exc:
            raise GitHubAdapterError(f"Failed to delete '{filepath}': {exc}") from exc

    # ── Private helpers ──────────────────────────────────────────────────────

    @contextmanager
    def _client(self) -> Iterator[Github]:
        client = Github(auth=Auth.Token(self._auth.get_token()))
        try:
            yield client
        finally:
            client.close()
