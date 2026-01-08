"""Unit tests for errors.py error handlers."""

from unittest.mock import (
    AsyncMock,
    MagicMock,
    patch,
)

import pydantic
import pytest
from fastapi import Request

from dbrx_api.errors import (
    handle_broad_exceptions,
    handle_databricks_connection_error,
    handle_databricks_errors,
    handle_pydantic_validation_errors,
)


class TestHandleBroadExceptions:
    """Tests for handle_broad_exceptions middleware."""

    @pytest.mark.asyncio
    @patch("dbrx_api.errors.log_response_info")
    async def test_successful_request(self, mock_log):
        """Test middleware passes through successful requests."""
        mock_request = MagicMock(spec=Request)
        mock_response = MagicMock()

        async def mock_call_next(request):
            return mock_response

        result = await handle_broad_exceptions(mock_request, mock_call_next)

        assert result == mock_response
        mock_log.assert_not_called()

    @pytest.mark.asyncio
    @patch("dbrx_api.errors.log_response_info")
    async def test_exception_returns_500(self, mock_log):
        """Test middleware catches exceptions and returns 500."""
        mock_request = MagicMock(spec=Request)

        async def mock_call_next(request):
            raise ValueError("Test error")

        result = await handle_broad_exceptions(mock_request, mock_call_next)

        assert result.status_code == 500
        mock_log.assert_called_once()


class TestHandlePydanticValidationErrors:
    """Tests for handle_pydantic_validation_errors handler."""

    @pytest.mark.asyncio
    @patch("dbrx_api.errors.log_response_info")
    async def test_validation_error(self, mock_log):
        """Test handling pydantic validation errors."""
        mock_request = MagicMock(spec=Request)

        # Create a real pydantic validation error
        class TestModel(pydantic.BaseModel):
            name: str
            value: int

        try:
            TestModel(name=123, value="not_int")
        except pydantic.ValidationError as exc:
            result = await handle_pydantic_validation_errors(mock_request, exc)

            # HTTP 422 Unprocessable Content
            assert result.status_code == 422
            mock_log.assert_called_once()


class TestHandleDatabricksErrors:
    """Tests for handle_databricks_errors handler."""

    @pytest.mark.asyncio
    @patch("dbrx_api.errors.log_response_info")
    async def test_unauthenticated_error(self, mock_log):
        """Test handling Unauthenticated error."""
        from databricks.sdk.errors import Unauthenticated

        mock_request = MagicMock(spec=Request)
        mock_request.url.path = "/test"

        exc = Unauthenticated("Auth failed")
        result = await handle_databricks_errors(mock_request, exc)

        assert result.status_code == 401
        mock_log.assert_called_once()

    @pytest.mark.asyncio
    @patch("dbrx_api.errors.log_response_info")
    async def test_permission_denied_error(self, mock_log):
        """Test handling PermissionDenied error."""
        from databricks.sdk.errors import PermissionDenied

        mock_request = MagicMock(spec=Request)
        mock_request.url.path = "/test"

        exc = PermissionDenied("Access denied")
        result = await handle_databricks_errors(mock_request, exc)

        assert result.status_code == 403
        mock_log.assert_called_once()

    @pytest.mark.asyncio
    @patch("dbrx_api.errors.log_response_info")
    async def test_not_found_error(self, mock_log):
        """Test handling NotFound error."""
        from databricks.sdk.errors import NotFound

        mock_request = MagicMock(spec=Request)
        mock_request.url.path = "/test"

        exc = NotFound("Resource not found")
        result = await handle_databricks_errors(mock_request, exc)

        assert result.status_code == 404
        mock_log.assert_called_once()

    @pytest.mark.asyncio
    @patch("dbrx_api.errors.log_response_info")
    async def test_bad_request_error(self, mock_log):
        """Test handling BadRequest error."""
        from databricks.sdk.errors import BadRequest

        mock_request = MagicMock(spec=Request)
        mock_request.url.path = "/test"

        exc = BadRequest("Invalid request")
        result = await handle_databricks_errors(mock_request, exc)

        assert result.status_code == 400
        mock_log.assert_called_once()

    @pytest.mark.asyncio
    @patch("dbrx_api.errors.log_response_info")
    async def test_generic_databricks_error(self, mock_log):
        """Test handling generic DatabricksError."""
        from databricks.sdk.errors import DatabricksError

        mock_request = MagicMock(spec=Request)
        mock_request.url.path = "/test"

        exc = DatabricksError("Generic error")
        result = await handle_databricks_errors(mock_request, exc)

        assert result.status_code == 502
        mock_log.assert_called_once()


class TestHandleDatabricksConnectionError:
    """Tests for handle_databricks_connection_error function."""

    def test_timeout_error(self):
        """Test handling timeout error."""
        error = Exception("Connection timeout")
        result = handle_databricks_connection_error(error)

        assert result.status_code == 503
        # Check content contains timeout message
        import json

        content = json.loads(result.body)
        assert "timed out" in content["detail"]

    def test_dns_error_name_not_known(self):
        """Test handling DNS resolution error."""
        error = Exception("name or service not known")
        result = handle_databricks_connection_error(error)

        assert result.status_code == 503
        import json

        content = json.loads(result.body)
        assert "resolve" in content["detail"]

    def test_dns_error_nodename(self):
        """Test handling DNS error with nodename."""
        error = Exception("nodename nor servname provided")
        result = handle_databricks_connection_error(error)

        assert result.status_code == 503
        import json

        content = json.loads(result.body)
        assert "resolve" in content["detail"]

    def test_connection_refused(self):
        """Test handling connection refused error."""
        error = Exception("connection refused")
        result = handle_databricks_connection_error(error)

        assert result.status_code == 503
        import json

        content = json.loads(result.body)
        assert "refused" in content["detail"]

    def test_ssl_error(self):
        """Test handling SSL error."""
        error = Exception("SSL certificate verify failed")
        result = handle_databricks_connection_error(error)

        assert result.status_code == 503
        import json

        content = json.loads(result.body)
        assert "SSL" in content["detail"]

    def test_generic_error(self):
        """Test handling generic connection error."""
        error = Exception("Some other error")
        result = handle_databricks_connection_error(error)

        assert result.status_code == 503
        import json

        content = json.loads(result.body)
        assert "Unable to connect" in content["detail"]
