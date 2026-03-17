"""AWS Glue entry point for bronze-layer Azure resource ingestion."""

import logging
import sys

from awsglue.utils import getResolvedOptions

from bronze.config.job_params import JobParams, parse_job_params
from bronze.core.spark import create_spark_session
import bronze.services  # noqa: F401 — triggers azure service registration
from bronze.services.base import AzureServiceRunner
from bronze.services.registry import get_service_definition

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

REQUIRED_ARGS = [
    "JOB_NAME",
    "WINDOW_DAYS",
    "ACTIVE_SERVICES",
    "CLIENT_ID",
    "ACCOUNT_ID",
    "S3_BUCKET",
    "ICEBERG_DATABASE",
]

OPTIONAL_ARGS = [
    "SUBSCRIPTION_ID",
]


def _get_subscription_ids(credential, explicit_id: str) -> list:
    """Return a list of subscription IDs to process.

    If explicit_id is provided, return just that one.
    Otherwise, list all subscriptions in the tenant.
    """
    if explicit_id:
        return [explicit_id]

    from azure.mgmt.resource import SubscriptionClient

    sub_client = SubscriptionClient(credential)
    subs = [s.subscription_id for s in sub_client.subscriptions.list()]
    logger.info("Discovered %d subscriptions: %s", len(subs), subs)
    return subs


def main():
    # getResolvedOptions fails on missing args, so handle optional ones separately
    raw_args = getResolvedOptions(sys.argv, REQUIRED_ARGS)
    try:
        optional = getResolvedOptions(sys.argv, OPTIONAL_ARGS)
        raw_args.update(optional)
    except Exception:
        logger.info("No optional args (SUBSCRIPTION_ID) provided, will discover subscriptions.")
    params = parse_job_params(raw_args)
    spark = create_spark_session(params)

    from bronze.auth.azure_auth import get_azure_credential

    credential = get_azure_credential()
    subscription_ids = _get_subscription_ids(credential, params.subscription_id)

    logger.info("Active services: %s", params.active_services)
    logger.info("Subscriptions to process: %s", subscription_ids)

    for sub_id in subscription_ids:
        logger.info("Processing subscription: %s", sub_id)
        # Create a params copy with this subscription's ID
        sub_params = JobParams(
            job_name=params.job_name,
            window_days=params.window_days,
            active_services=params.active_services,
            subscription_id=sub_id,
            client_id=params.client_id,
            account_id=params.account_id,
            iceberg_catalog=params.iceberg_catalog,
            iceberg_database=params.iceberg_database,
            s3_bucket=params.s3_bucket,
        )

        for service_name in params.active_services:
            definition = get_service_definition(service_name)
            if definition is None:
                logger.warning("Unknown service '%s', skipping.", service_name)
                continue

            runner = AzureServiceRunner(spark=spark, params=sub_params, definition=definition)
            runner.run()

    spark.stop()
    logger.info("Job complete.")


if __name__ == "__main__":
    main()
