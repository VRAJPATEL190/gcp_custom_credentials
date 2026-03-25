import logging
import os

from azure.identity import ClientSecretCredential

from bronze.auth.secrets import get_secret_json

logger = logging.getLogger(__name__)

AZURE_SECRET_NAME = "azure/finomics/focus-storage-sp"


def get_azure_credential() -> ClientSecretCredential:
    """Build an Azure credential from a JSON secret in AWS Secrets Manager.

    Secret 'azure/finomics/focus-storage-sp' must contain keys:
    tenant_id, client_id, client_secret.

    For local development, set env vars to bypass Secrets Manager:
        AZURE_TENANT_ID, AZURE_CLIENT_ID, AZURE_CLIENT_SECRET
    """
    tenant_id = os.environ.get("AZURE_TENANT_ID")
    client_id = os.environ.get("AZURE_CLIENT_ID")
    client_secret = os.environ.get("AZURE_CLIENT_SECRET")

    if tenant_id and client_id and client_secret:
        logger.info("Using Azure credentials from environment variables")
        return ClientSecretCredential(
            tenant_id=tenant_id,
            client_id=client_id,
            client_secret=client_secret,
        )

    logger.info("Fetching Azure credentials from Secrets Manager")
    secret = get_secret_json(AZURE_SECRET_NAME)

    return ClientSecretCredential(
        tenant_id=secret["tenant_id"],
        client_id=secret["client_id"],
        client_secret=secret["client_secret"],
    )
