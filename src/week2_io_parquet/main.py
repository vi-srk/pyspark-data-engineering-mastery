from datetime import date
import os
import sys
from typing import Sequence
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

OrderRow = tuple[int, str | None, str | None, float | None, date | None]


def create_spark_session(app_name: str = "Week2-IO-Parquet") -> SparkSession:
    """Create a local SparkSession bound explicitly to the active Python executable."""
    python_exe = sys.executable
    os.environ.setdefault("PYSPARK_PYTHON", python_exe)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", python_exe)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.pyspark.python", python_exe)
        .config("spark.pyspark.driver.python", python_exe)
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def get_orders_schema() -> StructType:
    """Define an explicit schema instead of relying on inferSchema=True."""
    return StructType(
        [
            StructField("order_id", IntegerType(), nullable=False),
            StructField("customer_name", StringType(), nullable=True),
            StructField("category", StringType(), nullable=True),
            StructField("amount", DoubleType(), nullable=True),
            StructField("order_date", DateType(), nullable=True),
        ]
    )


def build_orders_df(
    spark: SparkSession,
    rows: Sequence[OrderRow],
    schema: StructType | None = None,
) -> DataFrame:
    """Construct a typed orders DataFrame using an explicit StructType contract."""
    return spark.createDataFrame(rows, schema=schema or get_orders_schema())


def summarize_partitions(df: DataFrame, label: str) -> None:
    """Print partition count for a DataFrame stage."""
    print(f"{label} partitions: {df.rdd.getNumPartitions()}")


def sample_orders() -> list[OrderRow]:
    """Return sample order records matching get_orders_schema()."""
    return [
        (101, "Aarav Sharma", "Books", 29.99, date(2026, 10, 1)),
        (102, "Maya Patel", "Electronics", 149.50, date(2026, 10, 2)),
        (103, "Liam Chen", "Books", 19.00, date(2026, 10, 2)),
        (104, "Sofia Gomez", "Home", 85.25, date(2026, 10, 3)),
        (105, "Noah Kim", "Electronics", 299.00, date(2026, 10, 4)),
        (106, "Elena Novak", "Home", 42.75, date(2026, 10, 5)),
    ]


def main() -> None:
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        schema = get_orders_schema()
        df = build_orders_df(spark, sample_orders(), schema=schema)

        print("=== Schema ===")
        df.printSchema()

        summarize_partitions(df, "Initial DataFrame")
        summarize_partitions(df.repartition(2), "After repartition(2) [shuffle]")
        summarize_partitions(df.coalesce(1), "After coalesce(1) [no shuffle]")

        # Local file writes/reads remain commented out until Windows Hadoop binaries are configured:
        # output_dir = Path(__file__).resolve().parent / "output"
        # df.write.mode("overwrite").option("header", True).csv(str(output_dir / "orders_csv"))
        # df.write.mode("overwrite").parquet(str(output_dir / "orders_parquet"))

        print("=== Sample DataFrame Rows ===")
        df.show(truncate=False)
        print(f"Total rows in DataFrame: {df.count()}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()