"""Run the engagement job for one logical batch date."""
import argparse

from spark_jobs.common.crm import engagement
from spark_jobs.common.spark_session import get_spark_session


def run(spark, batch_date, lakehouse_root=None):
    engagement(spark, batch_date, lakehouse_root)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-date", required=True)
    parser.add_argument("--lakehouse-root")
    args = parser.parse_args()
    spark = get_spark_session("engagement")
    try:
        run(spark, args.batch_date, args.lakehouse_root)
    finally:
        spark.stop()
