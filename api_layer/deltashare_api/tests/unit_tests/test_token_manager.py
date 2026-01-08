"""Unit tests for dbrx_auth/token_manager.py."""

from datetime import (
    datetime,
    timedelta,
    timezone,
)
from unittest.mock import (
    MagicMock,
    patch,
)

import pytest

from dbrx_api.dbrx_auth.token_manager import TokenManager


class TestTokenManagerInit:
    """Tests for TokenManager initialization."""

    def test_init_without_cache(self):
        """Test initialization without cached token."""
        manager = TokenManager(
            client_id="test_client",
            client_secret="test_secret",
            account_id="test_account",
        )

        assert manager.client_id == "test_client"
        assert manager.cached_token is None
        assert manager.cached_expiry is None

    def test_init_with_valid_cache(self):
        """Test initialization with valid cached token."""
        expiry = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()

        manager = TokenManager(
            client_id="test_client",
            client_secret="test_secret",
            account_id="test_account",
            cached_token="cached_token",
            cached_expiry=expiry,
        )

        assert manager.cached_token == "cached_token"
        assert manager.cached_expiry is not None

    def test_init_with_invalid_cache_expiry(self):
        """Test initialization with invalid expiry format."""
        manager = TokenManager(
            client_id="test_client",
            client_secret="test_secret",
            account_id="test_account",
            cached_token="cached_token",
            cached_expiry="invalid_date",
        )

        # Invalid expiry should clear both token and expiry
        assert manager.cached_token is None
        assert manager.cached_expiry is None

    def test_init_with_naive_datetime(self):
        """Test initialization with naive datetime (no timezone)."""
        expiry = datetime.now().isoformat()  # naive datetime

        manager = TokenManager(
            client_id="test_client",
            client_secret="test_secret",
            account_id="test_account",
            cached_token="cached_token",
            cached_expiry=expiry,
        )

        # Should add UTC timezone
        assert manager.cached_expiry is not None
        assert manager.cached_expiry.tzinfo == timezone.utc


class TestTokenManagerGetToken:
    """Tests for TokenManager.get_token method."""

    @patch("dbrx_api.dbrx_auth.token_manager.get_auth_token")
    def test_get_token_no_cache(self, mock_get_auth):
        """Test getting token when no cache exists."""
        mock_get_auth.return_value = (
            "new_token",
            datetime.now(timezone.utc) + timedelta(hours=1),
        )

        manager = TokenManager(
            client_id="test_client",
            client_secret="test_secret",
            account_id="test_account",
        )

        token, expiry = manager.get_token()

        assert token == "new_token"
        mock_get_auth.assert_called_once()

    def test_get_token_valid_cache(self):
        """Test getting token when valid cache exists."""
        expiry = datetime.now(timezone.utc) + timedelta(hours=1)

        manager = TokenManager(
            client_id="test_client",
            client_secret="test_secret",
            account_id="test_account",
            cached_token="cached_token",
            cached_expiry=expiry.isoformat(),
        )

        with patch("dbrx_api.dbrx_auth.token_manager.get_auth_token") as mock_get_auth:
            token, _ = manager.get_token()

            assert token == "cached_token"
            mock_get_auth.assert_not_called()

    @patch("dbrx_api.dbrx_auth.token_manager.get_auth_token")
    def test_get_token_expiring_soon(self, mock_get_auth):
        """Test getting token when cached token expires soon."""
        expiry = datetime.now(timezone.utc) + timedelta(minutes=2)  # Less than 5 min

        mock_get_auth.return_value = (
            "new_token",
            datetime.now(timezone.utc) + timedelta(hours=1),
        )

        manager = TokenManager(
            client_id="test_client",
            client_secret="test_secret",
            account_id="test_account",
            cached_token="old_token",
            cached_expiry=expiry.isoformat(),
        )

        token, _ = manager.get_token()

        assert token == "new_token"
        mock_get_auth.assert_called_once()


class TestTokenManagerProperties:
    """Tests for TokenManager properties."""

    def test_cached_token_property(self):
        """Test cached_token property."""
        manager = TokenManager(
            client_id="test_client",
            client_secret="test_secret",
            account_id="test_account",
            cached_token="my_token",
            cached_expiry=(datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(),
        )

        assert manager.cached_token == "my_token"

    def test_cached_expiry_property(self):
        """Test cached_expiry property."""
        expiry = datetime.now(timezone.utc) + timedelta(hours=1)

        manager = TokenManager(
            client_id="test_client",
            client_secret="test_secret",
            account_id="test_account",
            cached_token="my_token",
            cached_expiry=expiry.isoformat(),
        )

        assert manager.cached_expiry is not None


class TestTokenManagerIsTokenValid:
    """Tests for TokenManager.is_token_valid method."""

    def test_is_token_valid_no_token(self):
        """Test token validity when no token exists."""
        manager = TokenManager(
            client_id="test_client",
            client_secret="test_secret",
            account_id="test_account",
        )

        assert manager.is_token_valid() is False

    def test_is_token_valid_expired(self):
        """Test token validity when token is expired."""
        expiry = datetime.now(timezone.utc) - timedelta(minutes=1)

        manager = TokenManager(
            client_id="test_client",
            client_secret="test_secret",
            account_id="test_account",
            cached_token="old_token",
            cached_expiry=expiry.isoformat(),
        )

        assert manager.is_token_valid() is False

    def test_is_token_valid_expiring_soon(self):
        """Test token validity when token expires soon."""
        expiry = datetime.now(timezone.utc) + timedelta(minutes=2)

        manager = TokenManager(
            client_id="test_client",
            client_secret="test_secret",
            account_id="test_account",
            cached_token="expiring_token",
            cached_expiry=expiry.isoformat(),
        )

        assert manager.is_token_valid() is False

    def test_is_token_valid_good_token(self):
        """Test token validity when token is valid."""
        expiry = datetime.now(timezone.utc) + timedelta(hours=1)

        manager = TokenManager(
            client_id="test_client",
            client_secret="test_secret",
            account_id="test_account",
            cached_token="valid_token",
            cached_expiry=expiry.isoformat(),
        )

        assert manager.is_token_valid() is True


class TestTokenManagerInvalidate:
    """Tests for TokenManager.invalidate_token method."""

    def test_invalidate_token(self):
        """Test invalidating cached token."""
        expiry = datetime.now(timezone.utc) + timedelta(hours=1)

        manager = TokenManager(
            client_id="test_client",
            client_secret="test_secret",
            account_id="test_account",
            cached_token="my_token",
            cached_expiry=expiry.isoformat(),
        )

        assert manager.cached_token is not None

        manager.invalidate_token()

        assert manager.cached_token is None
        assert manager.cached_expiry is None
