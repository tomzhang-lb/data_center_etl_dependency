"""ETL dependency checker / updater.

Invoked by Airflow. The script raises on any error and exits with a non-zero
status code, so the calling Airflow task is correctly marked as failed when
something goes wrong.
"""

import argparse
import json
import logging
import sys
import time
import boto3
from utils.ETLDependencyHelper import ETLDependencyHelper

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)

SECRET_NAME = "data_center_etl_dependency_db_test"
SLEEP_SECONDS = 5


# get RDS secret
def get_secrets(session, secret_name):
    """Fetch and parse a JSON secret from AWS Secrets Manager."""
    client = session.client(
        service_name="secretsmanager",
        region_name=session.region_name,
    )
    response = client.get_secret_value(SecretId=secret_name)
    return json.loads(response["SecretString"])


# parse the input args
def parse_args():
    parser = argparse.ArgumentParser(description="ETL Dependency Checker")
    parser.add_argument("--mode", required=True, help="check or update uow, possible value is check or update")
    parser.add_argument("--tgt_uow_id", required=True, help="Target UOW ID")
    parser.add_argument("--tgt_uow_value", required=False, help="Target UOW timestamp")
    parser.add_argument("--src_offset_steps_in_mins", required=False, help="Minutes to add for source UOW ID timestamp")
    return parser.parse_args()


# check source data with max retry configured in config table
def check_src_ready_with_retry(helper, tgt_uow_id, tgt_uow_value, src_offset_steps_in_mins):
    """Poll for source readiness up to the configured number of retries.

    Raises if the max-retry config is invalid or the source never becomes
    ready, so the failure propagates to Airflow.
    """
    retry_times = helper.check_max_retry(tgt_uow_id)
    if retry_times is None:
        raise ValueError(
            f"Invalid max-retry value ({retry_times!r}) returned for tgt_uow_id={tgt_uow_id}"
        )

    # Default the target UOW value from the config table when not supplied.
    if tgt_uow_value is None:
        tgt_uow_value = helper.get_uow_value(tgt_uow_id)
        logger.info(f"Resolved tgt_uow_value from config table: %s", tgt_uow_value)

    for attempt in range(1, retry_times + 1):
        src_ready_flag, df = helper.check_src_ready(tgt_uow_id, src_offset_steps_in_mins)
        helper.update_check_log(df)

        if src_ready_flag:
            logger.info("Source data is ready; finished checking successfully.")
            return True

        if attempt < retry_times:
            logger.info(
                "Source data not ready (attempt %d/%d); retrying in %d seconds...",
                attempt,
                retry_times,
                SLEEP_SECONDS,
            )
            time.sleep(SLEEP_SECONDS)

        if attempt == retry_times:
            logger.info(
                "Source data not ready (attempt %d/%d); max retries reached; abort checking!",
                attempt,
                retry_times,
            )


    raise RuntimeError(
        f"Source data is not ready after {retry_times} retries for tgt_uow_id={tgt_uow_id}"
    )


def main():
    args = parse_args()
    logger.info("mode: %s", args.mode)
    logger.info("tgt_uow_id: %s", args.tgt_uow_id)
    logger.info("tgt_uow_value: %s", args.tgt_uow_value)
    logger.info("src_offset_steps_in_mins: %s", args.src_offset_steps_in_mins)

    session = boto3.Session(profile_name="DataEngineer-859004686855")
    secret = get_secrets(session, SECRET_NAME)

    helper = ETLDependencyHelper(
        secret["host"],
        secret["username"],
        secret["password"],
        secret["port"],
        secret["dbname"],
    )
    try:
        if args.mode == "check":
            check_src_ready_with_retry(
                helper,
                args.tgt_uow_id,
                args.tgt_uow_value,
                args.src_offset_steps_in_mins,
            )
        elif args.mode == "update":
            helper.update_uow_value(
                args.tgt_uow_id,
                args.tgt_uow_value,
                args.src_offset_steps_in_mins,
            )
            updated_value = helper.get_uow_value(args.tgt_uow_id)
            logger.info("Updated UOW ID for %s to %s", args.tgt_uow_id, updated_value)
    finally:
        helper.close()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        # Log the full traceback and exit non-zero so Airflow fails the task.
        logger.exception("ETL dependency checker failed.")
        sys.exit(1)