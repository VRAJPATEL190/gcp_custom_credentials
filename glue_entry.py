"""AWS Glue entry point for bronze-layer Azure resource ingestion."""

import copy
import logging
import sys

from awsglue.utils import getResolvedOptions

from bronze.config.job_params import JobParams, parse_job_params
from bronze.core.iceberg import save_to_iceberg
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
    "S3_BUCKET",
    "ICEBERG_DATABASE",
]

OPTIONAL_ARGS = [
    "SUBSCRIPTION_ID",
    "ADDITIONAL_CLIENT_ID",
]


def _get_subscription_ids(credential, explicit_id: str) -> list:
    """Return a list of subscription IDs to process.

    If explicit_id is provided, return just that one.
    Otherwise, list all subscriptions in the tenant.
    """
    if explicit_id:
        return [explicit_id]

    from azure.mgmt.resource.subscriptions import SubscriptionClient

    sub_client = SubscriptionClient(credential)
    subs = [s.subscription_id for s in sub_client.subscriptions.list()]
    logger.info("Discovered %d subscriptions: %s", len(subs), subs)
    return subs


def _save_for_additional_client(spark, results: dict, definition, params: JobParams):
    """Re-stamp fetched records with the additional_client_id and save to Iceberg.

    This avoids calling the Azure API a second time — we just swap client_id
    on already-fetched data and write it again.
    """
    alt_params = JobParams(
        job_name=params.job_name,
        window_days=params.window_days,
        active_services=params.active_services,
        subscription_id=params.subscription_id,
        client_id=params.additional_client_id,
        additional_client_id=params.additional_client_id,
        iceberg_catalog=params.iceberg_catalog,
        iceberg_database=params.iceberg_database,
        s3_bucket=params.s3_bucket,
    )

    for fetcher in definition.resource_fetchers:
        table_name = fetcher.table_config.table_name
        if table_name not in results or not results[table_name]:
            continue
        duped = [copy.copy(r) for r in results[table_name]]
        for r in duped:
            r["client_id"] = params.additional_client_id
        save_to_iceberg(spark, duped, fetcher.table_config, alt_params)


def main():
    # getResolvedOptions fails if ANY arg in the list is missing,
    # so handle each optional arg individually
    raw_args = getResolvedOptions(sys.argv, REQUIRED_ARGS)
    for opt_arg in OPTIONAL_ARGS:
        try:
            raw_args.update(getResolvedOptions(sys.argv, [opt_arg]))
        except Exception:
            logger.info("Optional arg %s not provided, skipping.", opt_arg)
    params = parse_job_params(raw_args)
    spark = create_spark_session(params)

    from bronze.auth.azure_auth import get_azure_credential

    credential = get_azure_credential()
    subscription_ids = _get_subscription_ids(credential, params.subscription_id)

    if params.additional_client_id:
        logger.info("Additional client_id configured: %s", params.additional_client_id)

    logger.info("Active services: %s", params.active_services)
    logger.info("Subscriptions to process: %s", subscription_ids)

    for sub_id in subscription_ids:
        logger.info("Processing subscription: %s", sub_id)

        sub_params = JobParams(
            job_name=params.job_name,
            window_days=params.window_days,
            active_services=params.active_services,
            subscription_id=sub_id,
            client_id=params.client_id,
            additional_client_id=params.additional_client_id,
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
            results = runner.run()

            # If additional_client_id is set, re-stamp and save the same data under the second client_id
            if params.additional_client_id:
                logger.info("Duplicating data under additional client_id: %s", params.additional_client_id)
                _save_for_additional_client(spark, results, definition, sub_params)

    spark.stop()
    logger.info("Job complete.")


if __name__ == "__main__":
    main()
