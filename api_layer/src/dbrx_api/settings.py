"""Settings for the files API."""

from pathlib import Path
from typing import Optional

from pydantic import AliasChoices
from pydantic import Field
from pydantic_settings import BaseSettings
from pydantic_settings import SettingsConfigDict


def _env_files_for_settings() -> tuple[str, ...] | str:
    """Resolve ``.env`` paths next to ``api_layer/``, independent of process CWD.

    Pydantic's default ``env_file=".env"`` is relative to the **current working directory**.
    ``make run-dev`` uses cwd ``api_layer/``, but developers sometimes keep a second copy under
    ``src/``; this helper loads from fixed paths under ``api_layer`` so settings resolve reliably.

    **Order** (not from an external doc—just merge semantics): files are read in list order; when
    pydantic-settings merges multiple ``env_file`` paths, **later files override** earlier ones for
    duplicate keys. See: https://docs.pydantic.dev/latest/concepts/pydantic_settings/#dotenv-env-support

    Paths tried (only existing files are passed through):
    1. ``api_layer/.env`` — canonical for this repo (matches ``run.sh`` / Makefile cwd).
    2. ``api_layer/src/.env`` — optional overlay if present.
    """
    # api_layer/src/dbrx_api/settings.py -> parent x3 = api_layer
    api_layer = Path(__file__).resolve().parent.parent.parent
    ordered = (
        api_layer / ".env",
        api_layer / "src" / ".env",
    )
    found = tuple(str(p) for p in ordered if p.is_file())
    return found if found else ".env"


class Settings(BaseSettings):
    """
    Settings for the files API.

    [pydantic.BaseSettings](https://docs.pydantic.dev/latest/concepts/pydantic_settings/) is a popular
    framework for organizing, validating, and reading configuration values from a variety of sources
    including environment variables.

    This class automatically reads from:
    1. Environment variables (production - Azure Web App Configuration)
    2. ``api_layer/.env`` and optionally ``api_layer/src/.env`` (local development; see
       ``_env_files_for_settings``)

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
    """Datadog API key for APM/trace export when using ddtrace (optional if an agent supplies creds)."""

    dd_service: str = "deltashare-api"
    """Service name for Datadog APM (ddtrace) and Splunk source default; not used for log HTTP intake."""

    enable_datadog_apm: bool = False
    """When True and dd_service is set, call ddtrace.patch_all() at startup (``ddtrace`` is a core package dependency).

    Trace ``env`` is taken from the ``ENVIRONMENT`` process variable only (see ``monitoring/apm.py``), not ``DD_ENV``.
    """

    # Splunk HEC (structured JSON events; same shape as dbrx_api.monitoring.structured_log.StructuredFormatter)
    splunk_hec_token: Optional[str] = None
    """Splunk HTTP Event Collector token; when set, logs are forwarded to Splunk in addition to stdout."""

    splunk_host: str = "https://http-inputs-jll.splunkcloud.com"
    """Splunk HEC base URL (JLL Splunk Cloud default). Override only for a different HEC endpoint."""

    splunk_source: Optional[str] = None
    """Splunk HEC ``source``. If unset while ``splunk_hec_token`` is set, defaults to ``{dd_service}-{ENVIRONMENT}``."""

    splunk_sourcetype: str = "edp-api-sdk"
    """Splunk sourcetype for forwarded events. Override only if Splunk onboarding requires a different value."""

    splunk_ssl_verify: bool = False
    """TLS certificate verification for Splunk HEC. Prefer ``true`` in UAT/prod (``SPLUNK_SSL_VERIFY=true``)."""

    # Workflow System Configuration
    enable_workflow: bool = False
    """Enable workflow system for share pack provisioning (disabled by default)."""

    domain_db_connection_string: Optional[str] = None
    """PostgreSQL connection string for workflow domain database (separate from logging DB)."""

    # Azure Storage Queue for Workflow
    azure_queue_connection_string: Optional[str] = None
    """Azure Storage Queue connection string for workflow processing."""

    azure_queue_name: str = "sharepack-processing"
    """Azure Storage Queue name for share pack provisioning."""

    sync_queue_name: str = "sync-triggers"
    """Azure Storage Queue name for sync job triggers."""

    # Azure AD Sync (Graph API)
    azure_tenant_id: Optional[str] = None
    """Azure AD tenant ID for Graph API access."""

    graph_client_id: Optional[str] = None
    """Azure AD app client ID for Graph API (may differ from Databricks service principal)."""

    graph_client_secret: Optional[str] = None
    """Azure AD app client secret for Graph API."""

    # Notification Settings (SMTP)
    smtp_host: Optional[str] = None
    """SMTP server hostname for email notifications."""

    smtp_port: int = 587
    """SMTP server port (default: 587 for TLS)."""

    smtp_username: Optional[str] = None
    """SMTP authentication username."""

    smtp_password: Optional[str] = None
    """SMTP authentication password."""

    notification_from_email: str = "deltashare-noreply@jll.com"
    """From email address for notifications."""

    # SendGrid Settings
    sendgrid_api_key: Optional[str] = Field(
        default=None,
        validation_alias=AliasChoices(
            "SENDGRID_API_KEY",
            "sendgrid_api_key",
            "APPSETTING_SENDGRID_API_KEY",
        ),
    )
    """SendGrid API key for email notifications."""

    enable_notifications: bool = Field(
        default=False,
        validation_alias=AliasChoices(
            "ENABLE_NOTIFICATIONS",
            "enable_notifications",
            "APPSETTING_ENABLE_NOTIFICATIONS",
        ),
    )
    """Enable email notifications via SendGrid (disabled by default). When false, all outbound emails are suppressed."""

    allow_workflow_email_test: bool = False
    """When true, ``POST /api/workflow/email/test`` is allowed (SendGrid connectivity probe). Set via App Settings in UAT/dev only."""

    # Azure Cost Management
    azure_subscription_id: Optional[str] = None
    """Azure subscription ID for cost collection."""

    model_config = SettingsConfigDict(
        case_sensitive=False,
        env_file=_env_files_for_settings(),
        env_file_encoding="utf-8",
        extra="ignore",  # Ignore extra environment variables not defined in the model
        # In production, .env file won't exist and pydantic will read from system environment variables
        validate_default=True,  # Validate default values
    )
