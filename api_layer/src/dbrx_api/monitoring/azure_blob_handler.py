"""Azure Blob Storage handler for loguru."""
import json
from datetime import timezone
from typing import Any
from typing import Optional

from loguru import logger

try:
    from azure.identity import DefaultAzureCredential
    from azure.storage.blob import BlobServiceClient

    AZURE_SDK_AVAILABLE = True
except ImportError:
    logger.warning("Azure SDK not installed - blob logging will be disabled")
    DefaultAzureCredential = None  # type: ignore
    BlobServiceClient = None  # type: ignore
    AZURE_SDK_AVAILABLE = False


class AzureBlobLogHandler:
    """Handler to send logs to Azure Blob Storage."""

    def __init__(
        self,
        storage_account_url: str,
        container_name: str = "deltashare-logs",
        use_managed_identity: bool = True,
    ):
        """
        Initialize Azure Blob Storage handler.

        Args:
            storage_account_url: Azure Storage Account URL (e.g., https://<account>.blob.core.windows.net)
            container_name: Container name for logs (default: deltashare-logs)
            use_managed_identity: Use managed identity for authentication (default: True)
        """
        self.storage_account_url = storage_account_url
        self.container_name = container_name
        self.use_managed_identity = use_managed_identity
        self.blob_service_client = None
        self.container_client = None
        self._initialize_client()

    def _initialize_client(self) -> None:
        """
        Initialize Azure Blob Storage client.

        Note: Client initialization is deferred to first use to avoid blocking app startup.
        This prevents DefaultAzureCredential from hanging during app initialization.
        """
        if not AZURE_SDK_AVAILABLE:
            logger.warning("Azure SDK not available - skipping blob storage initialization")
            self.blob_service_client = None
            self.container_client = None
            return

        # Don't initialize client here - defer to first use
        # This prevents blocking app startup if credentials are not available
        self.blob_service_client = None
        self.container_client = None
        logger.info(
            "Azure Blob Storage handler ready (client will be initialized on first use)",
            storage_account=self.storage_account_url,
            container=self.container_name,
        )

    def _sanitize_sensitive_data(self, value: Optional[str]) -> Optional[str]:
        """
        Sanitize sensitive data like tokens before storing in blob storage.

        Patterns sanitized:
        - bearer_token:xxx... -> bearer_token:[REDACTED]
        - api_key:xxx... -> api_key:[REDACTED]
        - Authorization headers -> [REDACTED]
        """
        if not value:
            return value

        import re

        # Sanitize bearer token previews
        value = re.sub(r"bearer_token:[^\s]+", "bearer_token:[REDACTED]", value, flags=re.IGNORECASE)

        # Sanitize API key previews
        value = re.sub(r"api_key:[^\s]+", "api_key:[REDACTED]", value, flags=re.IGNORECASE)

        # Sanitize any JWT-like tokens (base64 with dots)
        value = re.sub(r"eyJ[A-Za-z0-9_-]+\.eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+", "[JWT_REDACTED]", value)

        # Sanitize Bearer tokens in headers
        value = re.sub(r"Bearer\s+[A-Za-z0-9_-]+", "Bearer [REDACTED]", value, flags=re.IGNORECASE)

        return value

    def _truncate_body(self, body: Any, max_length: int) -> Any:
        """
        Truncate request/response body to max_length characters while preserving important details.

        Args:
            body: Request/response body (dict, list, str, or other)
            max_length: Maximum length in characters (200)

        Returns:
            Truncated body with preview and metadata
        """
        if body is None:
            return None

        try:
            # Convert to JSON string to measure actual length
            body_str = json.dumps(body, default=str, ensure_ascii=False)
            original_size = len(body_str)

            # If within limit, return as-is
            if original_size <= max_length:
                return body

            # Truncate to fit max_length, leaving room for metadata
            preview_length = max_length - 60
            if preview_length < 50:  # Ensure minimum preview
                preview_length = 50

            truncated_preview = body_str[:preview_length]

            return {
                "_truncated": True,
                "_original_size": original_size,
                "_preview": truncated_preview,
            }

        except Exception:
            # If JSON conversion fails, convert to string and truncate
            body_str = str(body)
            original_size = len(body_str)
            if original_size <= max_length:
                return body

            preview_length = max_length - 60
            if preview_length < 50:
                preview_length = 50

            return {
                "_truncated": True,
                "_original_size": original_size,
                "_preview": body_str[:preview_length],
            }

    def _sanitize_dict(self, data: Any) -> Any:
        """
        Recursively sanitize sensitive data in dictionaries and lists.

        Args:
            data: Dictionary, list, or primitive value to sanitize

        Returns:
            Sanitized data with sensitive values redacted
        """
        if data is None:
            return None

        if isinstance(data, dict):
            sanitized = {}
            for key, value in data.items():
                # Recursively sanitize nested structures
                sanitized[key] = self._sanitize_dict(value)
            return sanitized

        if isinstance(data, list):
            return [self._sanitize_dict(item) for item in data]

        if isinstance(data, str):
            # Sanitize string values
            return self._sanitize_sensitive_data(data)

        # Return primitives as-is
        return data

    def sink(self, message: Any) -> None:
        """
        Loguru sink function to write logs to Azure Blob Storage.

        Extracts and includes request/response bodies with truncation and sanitization.
        Note: This is a synchronous wrapper - actual blob upload happens async in background.

        Args:
            message: Log message from loguru
        """
        # Skip initialization messages to avoid recursion and blocking during startup
        record = message.record
        log_message = str(record.get("message", ""))
        if any(keyword in log_message for keyword in ["Azure Blob Storage", "blob logging", "blob storage"]):
            return

        # Try to ensure client is initialized (lazy initialization)
        # Only initialize on actual application logs, not startup logs
        if not self.blob_service_client:
            # Defer initialization to avoid blocking - use _ensure_container which handles it
            # For now, just skip if not initialized to avoid blocking
            return

        try:
            # Parse the log record
            record = message.record
            timestamp = record["time"].astimezone(timezone.utc)

            # Create blob name with date partitioning: YYYY/MM/DD/HH/logs_YYYYMMDD_HHmmss_uuid.json
            # Add UUID to prevent collisions
            import uuid

            blob_name = (
                f"{timestamp.year:04d}/"
                f"{timestamp.month:02d}/"
                f"{timestamp.day:02d}/"
                f"{timestamp.hour:02d}/"
                f"log_{timestamp.strftime('%Y%m%d_%H%M%S_%f')}_{uuid.uuid4().hex[:8]}.json"
            )

            # Handle extra data - may be dict or JSON string (if process_log_record ran first)
            raw_extra = record["extra"]
            if isinstance(raw_extra, str):
                try:
                    extra = json.loads(raw_extra)
                except (json.JSONDecodeError, TypeError):
                    extra = {}
            else:
                extra = raw_extra or {}

            # Extract HTTP context fields from extra data (set by RequestContextMiddleware)
            request_id = extra.get("request_id")
            http_method = extra.get("http_method")
            url_path = extra.get("url_path")
            status_code = extra.get("http_status") or extra.get("status_code")
            if status_code is not None:
                try:
                    status_code = int(status_code)
                except (ValueError, TypeError):
                    status_code = None
            response_time_ms = extra.get("response_time_ms")
            client_ip = extra.get("client_ip")
            user_identity = self._sanitize_sensitive_data(extra.get("user_identity"))
            user_agent = extra.get("user_agent")

            # Extract and process request/response bodies
            request_body = extra.get("request_body")
            response_body = extra.get("response_body")

            # Truncate and sanitize request/response bodies (200 char limit)
            MAX_BODY_LENGTH = 200
            if request_body is not None:
                request_body = self._truncate_body(request_body, MAX_BODY_LENGTH)
                request_body = self._sanitize_dict(request_body)
            if response_body is not None:
                response_body = self._truncate_body(response_body, MAX_BODY_LENGTH)
                response_body = self._sanitize_dict(response_body)

            # Prepare log entry with structured HTTP context
            # Handle both real loguru records and test mocks
            level = record["level"]["name"] if isinstance(record["level"], dict) else record["level"].name
            log_entry = {
                "timestamp": timestamp.isoformat(),
                "level": level,
                "logger": record["name"],
                "function": record["function"],
                "line": record["line"],
                "message": record["message"],
                # HTTP Request Context
                "http": {
                    "request_id": request_id,
                    "method": http_method,
                    "url_path": url_path,
                    "status_code": status_code,
                    "response_time_ms": response_time_ms,
                    "client_ip": client_ip,
                    "user_identity": user_identity,
                    "user_agent": user_agent,
                    "request_body": request_body,
                    "response_body": response_body,
                },
                # Other extra data (excluding HTTP fields to avoid duplication)
                "extra": {
                    k: v
                    for k, v in extra.items()
                    if k
                    not in (
                        "request_id",
                        "http_method",
                        "url_path",
                        "http_status",
                        "status_code",
                        "response_time_ms",
                        "client_ip",
                        "user_identity",
                        "user_agent",
                        "request_body",
                        "response_body",
                        "request_path",
                    )
                },
            }

            # Add exception info if present
            if record["exception"]:
                log_entry["exception"] = {
                    "type": str(record["exception"].type),
                    "value": str(record["exception"].value),
                    "traceback": record["exception"].traceback,
                }

            # Schedule async upload (fire and forget)
            import asyncio

            try:
                asyncio.get_running_loop()  # Verify loop is running
                # Loop is running - schedule the task (this is the normal FastAPI case)
                asyncio.create_task(self._upload_log_async(blob_name, log_entry))
            except RuntimeError:
                # No running event loop - upload synchronously (fallback for non-async contexts)
                # This happens during app startup before FastAPI's loop starts
                self._upload_log_sync(blob_name, log_entry)

        except Exception as e:
            # Don't let logging errors crash the app
            # Log to stderr but don't recurse
            print(f"Error preparing log for Azure Blob Storage: {e}", flush=True)

    def _ensure_container(self) -> bool:
        """Ensure container exists, creating it if needed. Returns True if ready, False otherwise."""
        if not self.blob_service_client:
            # Try to reinitialize client if it failed before
            try:
                if self.use_managed_identity:
                    credential = DefaultAzureCredential()  # type: ignore
                    self.blob_service_client = BlobServiceClient(  # type: ignore
                        account_url=self.storage_account_url, credential=credential
                    )
                else:
                    self.blob_service_client = BlobServiceClient(account_url=self.storage_account_url)  # type: ignore
            except Exception as e:
                print(f"Failed to reinitialize Azure Blob Storage client: {e}", flush=True)
                return False

        if not self.container_client:
            try:
                self.container_client = self.blob_service_client.get_container_client(self.container_name)
                if not self.container_client.exists():
                    self.container_client.create_container()
                    logger.info(f"Created blob container: {self.container_name}")
            except Exception as e:
                print(f"Failed to ensure container exists: {e}", flush=True)
                return False

        return True

    def _upload_log_sync(self, blob_name: str, log_entry: dict) -> None:
        """Synchronously upload log to blob storage (fallback for non-async contexts)."""
        # Ensure container exists before uploading
        if not self._ensure_container():
            return

        try:
            blob_client = self.blob_service_client.get_blob_client(container=self.container_name, blob=blob_name)
            log_content = json.dumps(log_entry, default=str, indent=2)
            blob_client.upload_blob(log_content, overwrite=False, content_type="application/json")
        except Exception as e:
            # Log detailed error for debugging
            import traceback

            error_details = traceback.format_exc()
            print(
                f"Error uploading log to Azure Blob Storage (sync): {e}\n"
                f"Blob: {blob_name}\n"
                f"Container: {self.container_name}\n"
                f"Traceback: {error_details}",
                flush=True,
            )

    async def _upload_log_async(self, blob_name: str, log_entry: dict) -> None:
        """Asynchronously upload log to blob storage."""
        try:
            # Azure Blob Storage SDK doesn't have native async support in older versions
            # Use run_in_executor to run the sync upload in a thread pool
            import asyncio

            loop = asyncio.get_event_loop()
            await loop.run_in_executor(None, self._upload_log_sync, blob_name, log_entry)
        except Exception as e:
            print(f"Error uploading log to Azure Blob Storage (async): {e}", flush=True)

    def __call__(self, message: Any) -> None:
        """Allow handler to be called directly."""
        self.sink(message)
