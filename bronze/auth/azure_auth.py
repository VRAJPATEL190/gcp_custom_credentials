import logging

from azure.identity import ClientSecretCredential

from bronze.auth.secrets import get_secret_json

logger = logging.getLogger(__name__)

AZURE_SECRET_NAME = "azure/finomics/focus-storage-sp"


def get_azure_credential() -> ClientSecretCredential:
    """Build an Azure credential from a JSON secret in AWS Secrets Manager.

    Secret 'azure/finomics/focus-storage-sp' must contain keys:
    tenant_id, client_id, client_secret.
    """
    logger.info("Fetching Azure credentials from Secrets Manager")
    secret = get_secret_json(AZURE_SECRET_NAME)

    return ClientSecretCredential(
        tenant_id=secret["tenant_id"],
        client_id=secret["client_id"],
        client_secret=secret["client_secret"],
    )
