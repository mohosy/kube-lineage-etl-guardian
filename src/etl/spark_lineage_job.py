from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Spark canonical filter for lineage completeness")
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    spark = SparkSession.builder.appName("lineage-guardian-canonicalize").getOrCreate()

    raw = spark.read.json(args.input)
    canonical = raw.where(F.length(F.col("source_file_id")) > F.lit(0))

    canonical.write.mode("overwrite").parquet(args.output)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
