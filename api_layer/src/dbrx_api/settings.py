"""Settings for the files API."""

import os
from typing import Any
from typing import Dict
from typing import Optional

from loguru import logger
from pydantic_settings import BaseSettings
from pydantic_settings import SettingsConfigDict

from dbrx_api.config.keyvault_loader import KeyVaultError
from dbrx_api.config.keyvault_loader import KeyVaultLoader


class Settings(BaseSettings):
    """
    Settings for the files API.

    [pydantic.BaseSettings](https://docs.pydantic.dev/latest/concepts/pydantic_settings/) is a popular
    framework for organizing, validating, and reading configuration values from a variety of sources
    including environment variables.

    This class automatically reads from:
    1. Azure Key Vault (if AZURE_KEYVAULT_URL is set) - highest priority
    2. Environment variables (production - Azure Web App Configuration)
    3. .env file (local development) - if env var not set

    Environment variable names are treated case-insensitively, but the canonical
    names used in this project are lowercase (client_id, client_secret, account_id).

    Key Vault secret names use hyphens (e.g., 'client-id') and are automatically
    converted to underscore format (e.g., 'client_id') for Settings compatibility.
    """

    # Key Vault Configuration (not loaded from Key Vault itself)
    azure_keyvault_url: Optional[str] = None
    """Azure Key Vault URL. If set, all settings will be loaded from Key Vault."""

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

    azure_storage_logs_container: str = "deltashare-logs"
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

    model_config = SettingsConfigDict(
        case_sensitive=False,
        env_file=".env",  # Load from .env file if it exists (local development)
        env_file_encoding="utf-8",
        extra="ignore",  # Ignore extra environment variables not defined in the model
        # In production, .env file won't exist and pydantic will read from system environment variables
        validate_default=True,  # Validate default values
    )

    @staticmethod
    def _get_env_var_case_insensitive(name: str) -> str | None:
        """
        Fetch an environment variable ignoring case.

        This helps when App Service variables are provided in lowercase (e.g., azure_keyvault_url).
        """
        name_lower = name.lower()
        for key, value in os.environ.items():
            if key.lower() == name_lower:
                return value
        return None

    def __init__(self, **kwargs: Any) -> None:
        """
        Initialize Settings with Key Vault support.

        If AZURE_KEYVAULT_URL environment variable is set, loads all settings
        from Azure Key Vault. Otherwise, uses standard Pydantic Settings behavior
        (environment variables and .env file).
        """
        # Check for Key Vault URL in environment or kwargs
        keyvault_url = (
            kwargs.get("azure_keyvault_url")
            or os.getenv("AZURE_KEYVAULT_URL")
            or self._get_env_var_case_insensitive("AZURE_KEYVAULT_URL")
        )

        if keyvault_url:
            # Basic validation of Key Vault URL shape to avoid accidental blob/file URLs
            if ".vault.azure.net" not in keyvault_url:
                error_msg = (
                    "AZURE_KEYVAULT_URL must be a Key Vault endpoint "
                    "(e.g., https://<vault-name>.vault.azure.net/). "
                    f"Received: {keyvault_url}"
                )
                logger.error(error_msg)
                raise ValueError(error_msg)

            # Load from Key Vault
            try:
                logger.info("Loading settings from Azure Key Vault", vault_url=keyvault_url)
                loader = KeyVaultLoader(keyvault_url)
                keyvault_secrets = loader.load_all_secrets()

                # Convert all keys to lowercase for case-insensitive matching
                kv_values_lower = {k.lower(): v for k, v in keyvault_secrets.items()}
                kwargs_lower = {k.lower(): v for k, v in kwargs.items()}

                # Merge: Key Vault values first, then kwargs (allows explicit overrides for testing)
                merged_values = {**kv_values_lower, **kwargs_lower}

                # Set azure_keyvault_url in merged values
                merged_values["azure_keyvault_url"] = keyvault_url

                # Validate required fields are present
                self._validate_required_secrets(merged_values, keyvault_url)

                # Initialize with merged values
                super().__init__(**merged_values)

                logger.info(
                    "Settings loaded from Key Vault",
                    vault_url=keyvault_url,
                    secret_count=len(keyvault_secrets),
                )
            except KeyVaultError as e:
                error_msg = (
                    f"Failed to load settings from Azure Key Vault '{keyvault_url}': {e}. "
                    "Please ensure: "
                    "1. The Key Vault URL is correct, "
                    "2. Managed identity has 'Get' and 'List' permissions on secrets, "
                    "3. All required secrets exist in Key Vault."
                )
                logger.error(error_msg, vault_url=keyvault_url, error=str(e))
                raise ValueError(error_msg) from e
        else:
            # Standard Pydantic Settings behavior (env vars and .env file)
            super().__init__(**kwargs)

    @staticmethod
    def _validate_required_secrets(values: Dict[str, Any], vault_url: str) -> None:
        """
        Validate that all required Settings fields are present in Key Vault values.

        Args:
            values: Dictionary of settings values (lowercase keys)
            vault_url: Key Vault URL for error messages

        Raises:
            ValueError: If required secrets are missing
        """
        required_fields = ["client_id", "client_secret", "account_id"]
        missing_fields = []

        for field in required_fields:
            field_lower = field.lower()
            if field_lower not in values or not values[field_lower]:
                # Convert back to hyphenated format for Key Vault naming
                secret_name = field.replace("_", "-")
                missing_fields.append(secret_name)

        if missing_fields:
            missing_list = ", ".join(f"'{name}'" for name in missing_fields)
            error_msg = (
                f"Required secrets missing from Azure Key Vault '{vault_url}': {missing_list}. "
                f"Please ensure these secrets exist in Key Vault with hyphenated names "
                f"(e.g., 'client-id', 'client-secret', 'account-id')."
            )
            logger.error(error_msg, vault_url=vault_url, missing_secrets=missing_fields)
            raise ValueError(error_msg)
