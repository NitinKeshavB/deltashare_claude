"""Azure Key Vault loader for application settings."""

from typing import Any
from typing import Dict

from loguru import logger

try:
    from azure.core.exceptions import AzureError
    from azure.identity import DefaultAzureCredential
    from azure.keyvault.secrets import SecretClient

    KEYVAULT_SDK_AVAILABLE = True
except ImportError:
    logger.warning("Azure Key Vault SDK not installed - Key Vault loading will be disabled")
    DefaultAzureCredential = None  # type: ignore
    SecretClient = None  # type: ignore
    AzureError = Exception  # type: ignore
    KEYVAULT_SDK_AVAILABLE = False


class KeyVaultError(Exception):
    """Exception raised when Key Vault operations fail."""

    pass


class KeyVaultLoader:
    """Load application settings from Azure Key Vault."""

    def __init__(self, vault_url: str):
        """
        Initialize Key Vault loader.

        Args:
            vault_url: Azure Key Vault URL (e.g., https://<vault-name>.vault.azure.net/)

        Raises:
            KeyVaultError: If SDK is not available or initialization fails
        """
        if not KEYVAULT_SDK_AVAILABLE:
            raise KeyVaultError(
                "Azure Key Vault SDK not installed. Install with: pip install azure-keyvault-secrets"
            )

        self.vault_url = vault_url.rstrip("/")
        self._client: SecretClient | None = None
        self._initialize_client()

    def _initialize_client(self) -> None:
        """Initialize Azure Key Vault client with managed identity."""
        try:
            credential = DefaultAzureCredential()  # type: ignore
            self._client = SecretClient(vault_url=self.vault_url, credential=credential)  # type: ignore
            logger.info("Key Vault client initialized", vault_url=self.vault_url)
        except Exception as e:
            raise KeyVaultError(f"Failed to initialize Key Vault client: {e}") from e

    def load_all_secrets(self) -> Dict[str, str]:
        """
        Load all secrets from Key Vault and convert names to Settings format.

        Secret names in Key Vault use hyphens (e.g., 'client-id'),
        which are converted to underscores (e.g., 'client_id') for Settings compatibility.
        Conversion is case-insensitive.

        Returns:
            Dictionary mapping Settings field names to secret values

        Raises:
            KeyVaultError: If Key Vault is unreachable or access is denied
        """
        if not self._client:
            raise KeyVaultError("Key Vault client not initialized")

        secrets: Dict[str, str] = {}

        try:
            # List all secrets in the vault
            secret_properties = self._client.list_properties_of_secrets()  # type: ignore

            for secret_property in secret_properties:
                try:
                    # Get the secret value
                    secret = self._client.get_secret(secret_property.name)  # type: ignore
                    secret_name = secret_property.name

                    # Convert hyphenated name to underscore format (case-insensitive)
                    settings_key = self._convert_secret_name(secret_name)

                    # Store the value
                    secrets[settings_key] = secret.value  # type: ignore

                    logger.debug(
                        "Loaded secret from Key Vault",
                        secret_name=secret_name,
                        settings_key=settings_key,
                    )
                except AzureError as e:  # type: ignore
                    logger.warning(
                        f"Failed to retrieve secret '{secret_property.name}': {e}",
                        secret_name=secret_property.name,
                    )
                    # Continue loading other secrets even if one fails
                    continue

            logger.info(
                "Loaded secrets from Key Vault",
                vault_url=self.vault_url,
                secret_count=len(secrets),
            )

            return secrets

        except AzureError as e:  # type: ignore
            error_msg = f"Failed to access Key Vault '{self.vault_url}': {e}"
            logger.error(error_msg, vault_url=self.vault_url, error=str(e))
            raise KeyVaultError(error_msg) from e
        except Exception as e:
            error_msg = f"Unexpected error loading secrets from Key Vault: {e}"
            logger.error(error_msg, vault_url=self.vault_url, error=str(e))
            raise KeyVaultError(error_msg) from e

    @staticmethod
    def _convert_secret_name(secret_name: str) -> str:
        """
        Convert Key Vault secret name to Settings field name.

        Converts hyphens to underscores and lowercases the name.
        Example: 'client-id' -> 'client_id', 'Client-ID' -> 'client_id'

        Args:
            secret_name: Secret name from Key Vault (hyphenated, case-insensitive)

        Returns:
            Settings field name (underscore-separated, lowercase)
        """
        # Convert to lowercase and replace hyphens with underscores
        return secret_name.lower().replace("-", "_")

    def get_secret(self, secret_name: str) -> str | None:
        """
        Get a specific secret from Key Vault.

        Args:
            secret_name: Secret name in Key Vault (hyphenated format)

        Returns:
            Secret value or None if not found
        """
        if not self._client:
            raise KeyVaultError("Key Vault client not initialized")

        try:
            secret = self._client.get_secret(secret_name)  # type: ignore
            return secret.value  # type: ignore
        except AzureError as e:  # type: ignore
            logger.warning(f"Secret '{secret_name}' not found in Key Vault: {e}")
            return None
