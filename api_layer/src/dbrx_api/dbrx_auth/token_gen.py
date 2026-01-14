"""Module for generating Databricks authentication token.

NOTE: This module only handles token generation (OAuth2 Client Credentials flow).
Token caching is handled by the TokenManager class in token_manager.py, which
provides thread-safe in-memory caching stored in FastAPI's app.state.
"""

import base64
import json
import os
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from pathlib import Path
from typing import Tuple

import requests
from dotenv import load_dotenv

# Conditionally load from .env file if it exists (local development)
# In production (Azure Web App), environment variables are loaded from Key Vault at startup
env_file = Path(__file__).parent.parent.parent.parent / ".env"
if env_file.exists():
    load_dotenv(env_file)
    print(f"✓ Loaded environment variables from {env_file}")
else:
    print("⚠ No .env file found - using web app environment variables")


class CustomError(Exception):
    """Custom exception for token generation failures."""


def get_auth_token(exec_time_utc: datetime) -> Tuple[str, datetime]:
    """
    Generate an authentication token for Databricks API.

    Parameters
    ----------
    exec_time_utc : datetime
        Current execution time in UTC

    Returns
    -------
    Tuple[str, datetime]
        A tuple containing:
        - access_token: The OAuth access token
        - expires_at_utc: Expiration time as datetime object in UTC

    Raises
    ------
    CustomError
        If token generation fails for any reason

    """
    try:
        # NOTE: Token caching is handled by TokenManager class (in-memory, thread-safe)
        # This function only generates new tokens - no caching logic here

        # Read credentials from environment (loaded from Key Vault at startup or .env file)
        client_id = os.getenv("CLIENT_ID")
        client_secret = os.getenv("CLIENT_SECRET")
        account_id = os.getenv("ACCOUNT_ID")

        # Validate required environment variables
        if not all([client_id, client_secret, account_id]):
            raise CustomError(
                "Missing required environment variables: CLIENT_ID, CLIENT_SECRET, or ACCOUNT_ID. "
                "Ensure these are set in Azure Key Vault or .env file."
            )

        url = f"https://accounts.azuredatabricks.net/oidc/accounts/{account_id}/v1/token"

        # Prepare request payload
        payload = {"grant_type": "client_credentials", "scope": "all-apis"}

        # Encode credentials for Basic authentication
        credentials = f"{client_id}:{client_secret}"
        encoded_credentials = base64.b64encode(credentials.encode()).decode()

        headers = {"Authorization": f"Basic {encoded_credentials}"}

        # Get current UTC time
        created_at_utc = datetime.now(timezone.utc)

        # Send token request
        response = requests.post(url, headers=headers, data=payload, timeout=30)

        # Check response status
        if response.status_code != 200:
            raise CustomError(f"Token request failed with status {response.status_code}: " f"{response.text}")

        # Parse response
        try:
            token_data = response.json()
        except json.JSONDecodeError as e:
            raise CustomError(f"Failed to parse token response as JSON: {e}") from e

        # Extract token information
        access_token = token_data.get("access_token")
        token_expiry = token_data.get("expires_in", 3600)

        if not access_token:
            raise CustomError("Access token not found in response")

        # Calculate expiration time in UTC
        expires_at_utc = created_at_utc + timedelta(seconds=token_expiry)

        # NOTE: Token caching is handled by TokenManager (in-memory)
        # No need to store in environment variables or .env file

        return access_token, expires_at_utc

    except requests.exceptions.RequestException as e:
        raise CustomError(f"Network error during token request: {e}") from e
    except Exception as e:
        if isinstance(e, CustomError):
            raise
        raise CustomError(f"Unexpected error during token generation: {e}") from e
