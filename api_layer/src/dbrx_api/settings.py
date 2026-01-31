"""Settings for the files API."""

from typing import Optional

from pydantic_settings import BaseSettings
from pydantic_settings import SettingsConfigDict


class Settings(BaseSettings):
    """
    Settings for the files API.

    [pydantic.BaseSettings](https://docs.pydantic.dev/latest/concepts/pydantic_settings/) is a popular
    framework for organizing, validating, and reading configuration values from a variety of sources
    including environment variables.

    This class automatically reads from:
    1. Environment variables (production - Azure Web App Configuration)
    2. .env file (local development)

    Environment variable names are treated case-insensitively, but the canonical
    names used in this project are lowercase (client_id, client_secret, account_id).
    """

    # Databricks Workspace Configuration (DEPRECATED - use X-Workspace-URL header instead)
    dltshr_workspace_url: Optional[str] = None
    """Databricks workspace URL for reference/logging only. Actual workspace URL comes from X-Workspace-URL header."""

    # Databricks Authentication (Service Principal)
    client_id: str
    """Azure Service Principal Client ID for Databricks authentication (required)."""

    client_secret: str
    """Azure Service Principal Client Secret for Databricks authentication (required)."""

    account_id: str
    """Databricks Account ID for authentication (required)."""

    # Optional: Cached authentication token (managed automatically)
    databricks_token: Optional[str] = None
    """Cached Databricks OAuth access token (optional, auto-generated if not provided)."""

    token_expires_at_utc: Optional[str] = None
    """Expiration time for cached token in ISO format (optional, auto-managed)."""

    # Azure Storage for logs
    azure_storage_account_url: Optional[str] = None
    """Azure Storage Account URL for log storage (e.g., https://<account>.blob.core.windows.net)"""

    azure_storage_connection_string: Optional[str] = None
    """Azure Storage Account connection string (alternative to managed identity).
    If provided, will be used instead of DefaultAzureCredential."""

    azure_storage_sas_url: Optional[str] = None
    """Azure Storage Account SAS URL for blob container access.
    Format: https://<account>.blob.core.windows.net/<container>?<sas-token>
    If provided, will be used instead of connection string or managed identity."""

    azure_storage_logs_container: str = "logging"
    """Azure Blob Storage container name for logs."""

    enable_blob_logging: bool = False
    """Enable logging to Azure Blob Storage."""

    # PostgreSQL for critical logs
    postgresql_connection_string: Optional[str] = None
    """PostgreSQL connection string for critical log storage."""

    enable_postgresql_logging: bool = False
    """Enable logging to PostgreSQL database."""

    postgresql_log_table: str = "application_logs"
    """PostgreSQL table name for logs."""

    postgresql_min_log_level: str = "WARNING"
    """Minimum log level to store in PostgreSQL (WARNING, ERROR, CRITICAL)."""

    # Datadog Configuration
    dd_api_key: Optional[str] = None
    """Datadog API key for log ingestion (optional, required for Datadog logging)."""

    dd_service: str = "deltashare-api"
    """Datadog service name for APM and logging (default: deltashare-api)."""

    dd_env: Optional[str] = None
    """Datadog environment (dev/uat/prod, auto-detected from ENVIRONMENT if not provided)."""

    dd_site: str = "us3.datadoghq.com"
    """Datadog site URL (default: us3.datadoghq.com)."""

    enable_datadog_logging: bool = True
    """Enable logging to Datadog (enabled by default when dd_api_key is provided)."""

    model_config = SettingsConfigDict(
        case_sensitive=False,
        env_file=".env",  # Load from .env file if it exists (local development)
        env_file_encoding="utf-8",
        extra="ignore",  # Ignore extra environment variables not defined in the model
        # In production, .env file won't exist and pydantic will read from system environment variables
        validate_default=True,  # Validate default values
    )
