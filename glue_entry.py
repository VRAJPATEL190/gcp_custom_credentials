"""AWS Glue entry point for bronze-layer Azure resource ingestion."""

import logging
import sys

from awsglue.utils import getResolvedOptions

from bronze.config.job_params import parse_job_params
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
    "SUBSCRIPTION_ID",
    "CLIENT_ID",
    "ACCOUNT_ID",
    "S3_BUCKET",
]


def main():
    raw_args = getResolvedOptions(sys.argv, REQUIRED_ARGS)
    params = parse_job_params(raw_args)
    spark = create_spark_session(params)

    logger.info("Active services: %s", params.active_services)

    for service_name in params.active_services:
        definition = get_service_definition(service_name)
        if definition is None:
            logger.warning("Unknown service '%s', skipping.", service_name)
            continue

        runner = AzureServiceRunner(spark=spark, params=params, definition=definition)
        runner.run()

    spark.stop()
    logger.info("Job complete.")


if __name__ == "__main__":
    main()
