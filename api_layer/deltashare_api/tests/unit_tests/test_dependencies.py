"""Unit tests for dependencies.py."""

from unittest.mock import (
    AsyncMock,
    MagicMock,
    patch,
)

import httpx
import pytest

from dbrx_api.dependencies import (
    check_workspace_reachable,
    get_settings,
    get_token_manager,
    get_workspace_url,
    is_valid_databricks_url,
    verify_apim_request,
)


class TestIsValidDatabricksUrl:
    """Tests for is_valid_databricks_url function."""

    def test_valid_azure_url(self):
        """Test valid Azure Databricks URL."""
        assert is_valid_databricks_url("https://adb-123456789.12.azuredatabricks.net") is True

    def test_valid_azure_url_with_trailing_slash(self):
        """Test valid Azure Databricks URL with trailing slash."""
        assert is_valid_databricks_url("https://adb-123456789.12.azuredatabricks.net/") is True

    def test_valid_aws_url(self):
        """Test valid AWS Databricks URL."""
        assert is_valid_databricks_url("https://myworkspace.cloud.databricks.com") is True

    def test_valid_gcp_url(self):
        """Test valid GCP Databricks URL."""
        assert is_valid_databricks_url("https://myworkspace.gcp.databricks.com") is True

    def test_invalid_url_http(self):
        """Test invalid URL with HTTP protocol."""
        assert is_valid_databricks_url("http://adb-123456789.12.azuredatabricks.net") is False

    def test_invalid_url_wrong_domain(self):
        """Test invalid URL with wrong domain."""
        assert is_valid_databricks_url("https://example.com") is False

    def test_invalid_url_empty(self):
        """Test empty URL."""
        assert is_valid_databricks_url("") is False


class TestCheckWorkspaceReachable:
    """Tests for check_workspace_reachable function."""

    @pytest.mark.asyncio
    @patch("dbrx_api.dependencies.socket.gethostbyname")
    @patch("dbrx_api.dependencies.httpx.AsyncClient")
    async def test_workspace_reachable(self, mock_client_class, mock_dns):
        """Test workspace is reachable."""
        mock_dns.return_value = "1.2.3.4"

        mock_response = MagicMock()
        mock_response.status_code = 200

        mock_client = AsyncMock()
        mock_client.head = AsyncMock(return_value=mock_response)
        mock_client.__aenter__ = AsyncMock(return_value=mock_client)
        mock_client.__aexit__ = AsyncMock(return_value=None)
        mock_client_class.return_value = mock_client

        is_reachable, error = await check_workspace_reachable(
            "https://adb-123.12.azuredatabricks.net"
        )

        assert is_reachable is True
        assert error == ""

    @pytest.mark.asyncio
    @patch("dbrx_api.dependencies.socket.gethostbyname")
    async def test_workspace_dns_failure(self, mock_dns):
        """Test workspace DNS resolution failure."""
        import socket

        mock_dns.side_effect = socket.gaierror("DNS resolution failed")

        is_reachable, error = await check_workspace_reachable(
            "https://nonexistent.azuredatabricks.net"
        )

        assert is_reachable is False
        assert "could not be resolved" in error

    @pytest.mark.asyncio
    @patch("dbrx_api.dependencies.socket.gethostbyname")
    @patch("dbrx_api.dependencies.httpx.AsyncClient")
    async def test_workspace_timeout(self, mock_client_class, mock_dns):
        """Test workspace connection timeout."""
        mock_dns.return_value = "1.2.3.4"

        mock_client = AsyncMock()
        mock_client.head = AsyncMock(side_effect=httpx.TimeoutException("Timeout"))
        mock_client.__aenter__ = AsyncMock(return_value=mock_client)
        mock_client.__aexit__ = AsyncMock(return_value=None)
        mock_client_class.return_value = mock_client

        is_reachable, error = await check_workspace_reachable(
            "https://adb-123.12.azuredatabricks.net"
        )

        assert is_reachable is False
        assert "timed out" in error

    @pytest.mark.asyncio
    @patch("dbrx_api.dependencies.socket.gethostbyname")
    @patch("dbrx_api.dependencies.httpx.AsyncClient")
    async def test_workspace_connection_refused(self, mock_client_class, mock_dns):
        """Test workspace connection refused."""
        mock_dns.return_value = "1.2.3.4"

        mock_client = AsyncMock()
        mock_client.head = AsyncMock(
            side_effect=httpx.ConnectError("connection refused")
        )
        mock_client.__aenter__ = AsyncMock(return_value=mock_client)
        mock_client.__aexit__ = AsyncMock(return_value=None)
        mock_client_class.return_value = mock_client

        is_reachable, error = await check_workspace_reachable(
            "https://adb-123.12.azuredatabricks.net"
        )

        assert is_reachable is False
        assert "refused" in error

    @pytest.mark.asyncio
    @patch("dbrx_api.dependencies.socket.gethostbyname")
    @patch("dbrx_api.dependencies.httpx.AsyncClient")
    async def test_workspace_dns_error_in_http(self, mock_client_class, mock_dns):
        """Test workspace DNS error during HTTP request."""
        mock_dns.return_value = "1.2.3.4"

        mock_client = AsyncMock()
        mock_client.head = AsyncMock(
            side_effect=httpx.ConnectError("name or service not known")
        )
        mock_client.__aenter__ = AsyncMock(return_value=mock_client)
        mock_client.__aexit__ = AsyncMock(return_value=None)
        mock_client_class.return_value = mock_client

        is_reachable, error = await check_workspace_reachable(
            "https://adb-123.12.azuredatabricks.net"
        )

        assert is_reachable is False
        assert "could not be resolved" in error


class TestGetWorkspaceUrl:
    """Tests for get_workspace_url dependency."""

    @pytest.mark.asyncio
    async def test_missing_header(self):
        """Test missing workspace URL header."""
        from fastapi import HTTPException

        with pytest.raises(HTTPException) as exc_info:
            await get_workspace_url("")

        assert exc_info.value.status_code == 400
        assert "required" in exc_info.value.detail

    @pytest.mark.asyncio
    async def test_http_url_rejected(self):
        """Test HTTP URL is rejected."""
        from fastapi import HTTPException

        with pytest.raises(HTTPException) as exc_info:
            await get_workspace_url("http://adb-123.12.azuredatabricks.net")

        assert exc_info.value.status_code == 400
        assert "HTTPS" in exc_info.value.detail

    @pytest.mark.asyncio
    async def test_invalid_domain_rejected(self):
        """Test invalid domain is rejected."""
        from fastapi import HTTPException

        with pytest.raises(HTTPException) as exc_info:
            await get_workspace_url("https://example.com")

        assert exc_info.value.status_code == 400
        assert "Invalid Databricks workspace URL" in exc_info.value.detail

    @pytest.mark.asyncio
    @patch("dbrx_api.dependencies.check_workspace_reachable")
    async def test_unreachable_workspace(self, mock_check):
        """Test unreachable workspace returns 502."""
        from fastapi import HTTPException

        mock_check.return_value = (False, "Connection failed")

        with pytest.raises(HTTPException) as exc_info:
            await get_workspace_url("https://adb-123.12.azuredatabricks.net")

        assert exc_info.value.status_code == 502

    @pytest.mark.asyncio
    @patch("dbrx_api.dependencies.check_workspace_reachable")
    async def test_valid_url_success(self, mock_check):
        """Test valid URL returns normalized URL."""
        mock_check.return_value = (True, "")

        result = await get_workspace_url("https://adb-123.12.azuredatabricks.net/")

        # Should strip trailing slash
        assert result == "https://adb-123.12.azuredatabricks.net"


class TestGetSettings:
    """Tests for get_settings dependency."""

    def test_get_settings_from_request(self):
        """Test getting settings from request state."""
        mock_settings = MagicMock()

        mock_request = MagicMock()
        mock_request.app.state.settings = mock_settings

        result = get_settings(mock_request)

        assert result == mock_settings


class TestGetTokenManager:
    """Tests for get_token_manager dependency."""

    def test_get_token_manager_from_request(self):
        """Test getting token manager from request state."""
        mock_manager = MagicMock()

        mock_request = MagicMock()
        mock_request.app.state.token_manager = mock_manager

        result = get_token_manager(mock_request)

        assert result == mock_manager


class TestVerifyApimRequest:
    """Tests for verify_apim_request dependency."""

    @pytest.mark.asyncio
    async def test_apim_header_present(self):
        """Test returns True when APIM header is present."""
        mock_request = MagicMock()

        result = await verify_apim_request(mock_request, "some_value")

        assert result is True

    @pytest.mark.asyncio
    async def test_apim_header_absent(self):
        """Test returns False when APIM header is absent."""
        mock_request = MagicMock()

        result = await verify_apim_request(mock_request, None)

        assert result is False
