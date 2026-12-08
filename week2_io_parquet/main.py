from datetime import date
import os
import sys
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


def create_spark_session(app_name: str = "Week2-IO-Parquet") -> SparkSession:
    """Create a local SparkSession bound explicitly to the active Python executable."""
    python_exe = sys.executable
    os.environ["PYSPARK_PYTHON"] = python_exe
    os.environ["PYSPARK_DRIVER_PYTHON"] = python_exe

    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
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


def main() -> None:
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        # Paths kept ready for when local Hadoop file writes are enabled
        # output_dir = Path(__file__).resolve().parent / "output"
        # csv_path = output_dir / "orders_csv"
        # parquet_path = output_dir / "orders_parquet"

        schema = get_orders_schema()

        # Sample rows with explicit Python types matching the schema
        rows = [
            (101, "Aarav Sharma", "Books", 29.99, date(2026, 10, 1)),
            (102, "Maya Patel", "Electronics", 149.50, date(2026, 10, 2)),
            (103, "Liam Chen", "Books", 19.00, date(2026, 10, 2)),
            (104, "Sofia Gomez", "Home", 85.25, date(2026, 10, 3)),
            (105, "Noah Kim", "Electronics", 299.00, date(2026, 10, 4)),
            (106, "Elena Novak", "Home", 42.75, date(2026, 10, 5)),
        ]

        df = spark.createDataFrame(rows, schema=schema)

        print("=== Schema ===")
        df.printSchema()

        print(f"Initial DataFrame partitions: {df.rdd.getNumPartitions()}")

        # Local file writes/reads skipped for now due to Windows Hadoop native library mismatch
        # df.write.mode("overwrite").option("header", True).csv(str(csv_path))
        # df.write.mode("overwrite").parquet(str(parquet_path))
        # parquet_df = spark.read.schema(schema).parquet(str(parquet_path))

        print("=== Sample DataFrame Rows ===")
        df.show(truncate=False)
        print(f"Total rows in DataFrame: {df.count()}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()