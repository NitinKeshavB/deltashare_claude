"""PostgreSQL handler for loguru - stores critical logs in database."""
import json
from datetime import timezone
from typing import Any
from typing import Optional

from loguru import logger

try:
    import asyncpg
    from asyncpg import Pool

    ASYNCPG_AVAILABLE = True
except ImportError:
    logger.warning("asyncpg not installed - PostgreSQL logging will be disabled")
    asyncpg = None  # type: ignore
    Pool = None  # type: ignore
    ASYNCPG_AVAILABLE = False


class PostgreSQLLogHandler:
    """Handler to send critical logs to PostgreSQL database."""

    def __init__(
        self,
        connection_string: str,
        table_name: str = "application_logs",
        min_level: str = "WARNING",
    ):
        """
        Initialize PostgreSQL handler.

        Args:
            connection_string: PostgreSQL connection string
            table_name: Table name for logs (default: application_logs)
            min_level: Minimum log level to store (default: WARNING)
        """
        self.connection_string = connection_string
        self.table_name = table_name
        self.min_level = min_level
        self.pool: Optional[Pool] = None
        self._pool_init_lock: Optional[any] = None  # Async lock for pool initialization
        self._level_priority = {
            "TRACE": 0,
            "DEBUG": 1,
            "INFO": 2,
            "SUCCESS": 3,
            "WARNING": 4,
            "ERROR": 5,
            "CRITICAL": 6,
        }
        self._min_priority = self._level_priority.get(min_level, 4)

    def _extract_method_from_path(self, request_path: Optional[str]) -> Optional[str]:
        """Extract HTTP method from request_path like 'GET /api/shares'."""
        if not request_path:
            return None
        parts = request_path.split(" ", 1)
        return parts[0] if parts else None

    def _extract_path_from_request_path(self, request_path: Optional[str]) -> Optional[str]:
        """Extract URL path from request_path like 'GET /api/shares'."""
        if not request_path:
            return None
        parts = request_path.split(" ", 1)
        return parts[1] if len(parts) > 1 else None

    def _sanitize_sensitive_data(self, value: Optional[str]) -> Optional[str]:
        """
        Sanitize sensitive data like tokens before storing in database.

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

        Simple approach: truncate the JSON string representation to max_length and store as preview.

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
            # Reserve ~60 chars for metadata: {"_truncated":true,"_original_size":12345,"_preview":"..."}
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

    async def _ensure_pool(self) -> None:
        """Ensure asyncpg connection pool is initialized."""
        if not ASYNCPG_AVAILABLE:
            logger.warning("asyncpg not available - PostgreSQL logging disabled")
            return

        try:
            self.pool = await asyncpg.create_pool(self.connection_string, min_size=2, max_size=10, command_timeout=60)  # type: ignore
            logger.info("PostgreSQL logging pool initialized")

            # Create table if it doesn't exist
            await self._create_table_if_not_exists()

        except Exception as e:
            logger.error(f"Failed to initialize PostgreSQL logging pool: {e}")
            self.pool = None

    async def initialize_pool(self) -> None:
        """Initialize asyncpg connection pool (alias for _ensure_pool)."""
        await self._ensure_pool()

    async def _create_table_if_not_exists(self) -> None:
        """Create logs table if it doesn't exist."""
        if not self.pool:
            return

        create_table_sql = f"""
        CREATE TABLE IF NOT EXISTS {self.table_name} (
            id BIGSERIAL PRIMARY KEY,
            timestamp TIMESTAMPTZ NOT NULL,
            level VARCHAR(20) NOT NULL,
            message TEXT NOT NULL,

            -- HTTP Request Context (dedicated columns for easy querying)
            request_id UUID,
            http_method VARCHAR(10),
            url_path VARCHAR(500),
            status_code SMALLINT,
            response_time_ms DECIMAL(10, 2),
            client_ip VARCHAR(45),
            user_identity VARCHAR(255),
            user_agent TEXT,

            -- Request/Response Bodies (for debugging and auditing)
            request_body JSONB,
            response_body JSONB,

            -- Code Location
            logger_name VARCHAR(255),
            function_name VARCHAR(255),
            line_number INTEGER,

            -- Exception Details
            exception_type VARCHAR(255),
            exception_value TEXT,
            exception_traceback TEXT,

            -- Flexible storage for additional data
            extra_data JSONB,
            created_at TIMESTAMPTZ DEFAULT NOW()
        );

        -- Create indexes for common queries
        CREATE INDEX IF NOT EXISTS idx_{self.table_name}_timestamp ON {self.table_name}(timestamp DESC);
        CREATE INDEX IF NOT EXISTS idx_{self.table_name}_level ON {self.table_name}(level);
        CREATE INDEX IF NOT EXISTS idx_{self.table_name}_status_code ON {self.table_name}(status_code);
        CREATE INDEX IF NOT EXISTS idx_{self.table_name}_request_id ON {self.table_name}(request_id);
        CREATE INDEX IF NOT EXISTS idx_{self.table_name}_http_method ON {self.table_name}(http_method);
        CREATE INDEX IF NOT EXISTS idx_{self.table_name}_client_ip ON {self.table_name}(client_ip);
        CREATE INDEX IF NOT EXISTS idx_{self.table_name}_user_identity ON {self.table_name}(user_identity);
        CREATE INDEX IF NOT EXISTS idx_{self.table_name}_created_at ON {self.table_name}(created_at DESC);
        CREATE INDEX IF NOT EXISTS idx_{self.table_name}_extra_data ON {self.table_name} USING GIN(extra_data);
        """

        try:
            async with self.pool.acquire() as conn:
                await conn.execute(create_table_sql)
            logger.info(f"Application logs table '{self.table_name}' ready")
        except Exception as e:
            logger.error(f"Failed to create logs table: {e}")

    def sink(self, message: Any) -> None:
        """
        Loguru sink function to write logs to PostgreSQL.

        Note: This is a synchronous wrapper - actual DB write happens async in background.
        Pool is lazily initialized on first use to ensure it's created in the correct event loop.

        Args:
            message: Log message from loguru
        """
        try:
            record = message.record

            # Check if log level meets minimum threshold
            # Handle both real loguru records and test mocks
            level_name = record["level"]["name"] if isinstance(record["level"], dict) else record["level"].name
            level_priority = self._level_priority.get(level_name, 0)
            if level_priority < self._min_priority:
                return

            timestamp = record["time"].astimezone(timezone.utc)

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
            http_method = extra.get("http_method") or self._extract_method_from_path(extra.get("request_path"))
            url_path = extra.get("url_path") or self._extract_path_from_request_path(extra.get("request_path"))
            # Try multiple field names for status code (http_status from middleware, status_code from error handlers)
            status_code = extra.get("http_status") or extra.get("status_code")
            # Ensure status_code is an integer if present
            if status_code is not None:
                try:
                    status_code = int(status_code)
                except (ValueError, TypeError):
                    status_code = None
            response_time_ms = extra.get("response_time_ms")
            client_ip = extra.get("client_ip")
            # Sanitize user_identity to remove token previews
            user_identity = self._sanitize_sensitive_data(extra.get("user_identity"))
            user_agent = extra.get("user_agent")

            # Extract request/response bodies (sanitized and truncated)
            request_body = extra.get("request_body")
            response_body = extra.get("response_body")

            # Truncate and sanitize request/response bodies to avoid clogging database
            # Limit to 200 chars while preserving important details
            MAX_BODY_LENGTH = 200
            if request_body is not None:
                request_body = self._truncate_body(request_body, MAX_BODY_LENGTH)
                request_body = self._sanitize_dict(request_body)
                # Convert to JSON string for JSONB column (asyncpg expects JSON strings, not dicts)
                request_body = json.dumps(request_body, default=str) if request_body is not None else None
            if response_body is not None:
                response_body = self._truncate_body(response_body, MAX_BODY_LENGTH)
                response_body = self._sanitize_dict(response_body)
                # Convert to JSON string for JSONB column (asyncpg expects JSON strings, not dicts)
                response_body = json.dumps(response_body, default=str) if response_body is not None else None

            # Remove extracted fields from extra_data to avoid duplication
            extra_for_json = {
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
            }

            # Prepare log data with dedicated columns
            log_data = {
                "timestamp": timestamp,
                "level": level_name,
                "message": record["message"],
                # HTTP Context
                "request_id": request_id,
                "http_method": http_method,
                "url_path": url_path,
                "status_code": status_code,
                "response_time_ms": float(response_time_ms) if response_time_ms is not None else None,
                "client_ip": client_ip,
                "user_identity": user_identity,
                "user_agent": user_agent,
                # Request/Response Bodies (sanitized)
                "request_body": request_body,
                "response_body": response_body,
                # Code Location
                "logger_name": record["name"],
                "function_name": record["function"],
                "line_number": record["line"],
                # Exception (filled below if present)
                "exception_type": None,
                "exception_value": None,
                "exception_traceback": None,
                # Remaining extra data (sanitized to remove any tokens)
                "extra_data": self._sanitize_sensitive_data(json.dumps(extra_for_json, default=str))
                if extra_for_json
                else None,
            }

            # Add exception info if present
            if record["exception"]:
                log_data["exception_type"] = str(record["exception"].type.__name__)
                log_data["exception_value"] = str(record["exception"].value)
                # Store formatted traceback
                import traceback as tb

                log_data["exception_traceback"] = "".join(
                    tb.format_exception(
                        record["exception"].type, record["exception"].value, record["exception"].traceback
                    )
                )

            # Schedule async insert (fire and forget)
            import asyncio

            try:
                asyncio.get_running_loop()  # Verify loop is running
                # Loop is running - schedule the task (this is the normal FastAPI case)
                asyncio.create_task(self._insert_log_with_lazy_init(log_data))
            except RuntimeError:
                # No running event loop - skip database logging
                # This happens during app startup before FastAPI's loop starts
                pass

        except Exception as e:
            # Don't let logging errors crash the app
            print(f"Error writing log to PostgreSQL: {e}", flush=True)

    async def _insert_log_with_lazy_init(self, log_data: dict) -> None:
        """
        Initialize pool if needed, then insert log entry.

        This ensures the pool is created in the current (FastAPI's) event loop.
        Uses an async lock to prevent race conditions during initialization.

        Args:
            log_data: Dictionary containing log data
        """
        import asyncio

        # Create lock on first use (must be done inside running event loop)
        if self._pool_init_lock is None:
            self._pool_init_lock = asyncio.Lock()

        # If pool not ready, either initialize or wait for initialization
        if not self.pool:
            async with self._pool_init_lock:
                # Double-check after acquiring lock
                if not self.pool:
                    await self._ensure_pool()

        # Now insert the log (pool should be ready)
        await self._insert_log(log_data)

    async def _insert_log(self, log_data: dict) -> None:
        """
        Insert log entry into PostgreSQL.

        Args:
            log_data: Dictionary containing log data
        """
        if not self.pool:
            return

        insert_sql = f"""
        INSERT INTO {self.table_name} (
            timestamp, level, message,
            request_id, http_method, url_path, status_code, response_time_ms,
            client_ip, user_identity, user_agent,
            request_body, response_body,
            logger_name, function_name, line_number,
            exception_type, exception_value, exception_traceback,
            extra_data
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)
        """

        try:
            # Convert request_id string to UUID if present
            import uuid

            request_id = log_data.get("request_id")
            request_id_uuid = uuid.UUID(request_id) if request_id else None

            # Convert request_body and response_body to JSON strings for JSONB columns
            # asyncpg's JSONB type expects JSON strings, not Python dicts
            request_body = log_data.get("request_body")
            response_body = log_data.get("response_body")

            # Ensure they're JSON strings (defensive - should already be strings from sink())
            if request_body is not None:
                if isinstance(request_body, dict):
                    request_body = json.dumps(request_body, default=str)
                elif not isinstance(request_body, str):
                    # If it's not a dict or string, convert to string
                    request_body = json.dumps(request_body, default=str)
            if response_body is not None:
                if isinstance(response_body, dict):
                    response_body = json.dumps(response_body, default=str)
                elif not isinstance(response_body, str):
                    # If it's not a dict or string, convert to string
                    response_body = json.dumps(response_body, default=str)

            async with self.pool.acquire() as conn:
                await conn.execute(
                    insert_sql,
                    log_data["timestamp"],
                    log_data["level"],
                    log_data["message"],
                    request_id_uuid,
                    log_data.get("http_method"),
                    log_data.get("url_path"),
                    log_data.get("status_code"),
                    log_data.get("response_time_ms"),
                    log_data.get("client_ip"),
                    log_data.get("user_identity"),
                    log_data.get("user_agent"),
                    request_body,  # Use converted value
                    response_body,  # Use converted value
                    log_data.get("logger_name"),
                    log_data.get("function_name"),
                    log_data.get("line_number"),
                    log_data.get("exception_type"),
                    log_data.get("exception_value"),
                    log_data.get("exception_traceback"),
                    log_data.get("extra_data"),
                )
        except Exception as e:
            print(f"Failed to insert log into PostgreSQL: {e}", flush=True)

    async def close(self) -> None:
        """Close the connection pool."""
        if self.pool:
            await self.pool.close()
            logger.info("PostgreSQL logging pool closed")

    def __call__(self, message: Any) -> None:
        """Allow handler to be called directly."""
        self.sink(message)
