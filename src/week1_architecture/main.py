import os
import sys
import time

# Force PySpark workers and driver to use the active uv Python environment
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, when


def create_spark_session(app_name: str = "Week1-Spark-Architecture") -> SparkSession:
    """Initialize a lightweight local SparkSession."""
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def classify_orders(df: DataFrame) -> DataFrame:
    """Filter orders >= $50 and categorize them into medium or large."""
    return (
        df.filter(col("amount") >= 50.0)
        .withColumn(
            "order_size",
            when(col("amount") >= 500.0, "large").otherwise("medium"),
        )
        .select("event_id", "country", "amount", "order_size")
    )


def main() -> None:
    spark = create_spark_session()
    try:
        print(f"Spark Version: {spark.version}")
        print("Spark UI available at: http://localhost:4040")

        sample_rows = [
            ("evt-1", "US", 120.0),
            ("evt-2", "IN", 45.0),
            ("evt-3", "CA", 650.0),
            ("evt-4", "US", 15.0),
            ("evt-5", "DE", 980.0),
        ]
        df = spark.createDataFrame(sample_rows, ["event_id", "country", "amount"])

        # Lazy transformation: builds the plan without running jobs yet
        transformed_df = classify_orders(df)
        transformed_df.explain(mode="simple")

        # Actions: trigger actual Spark jobs
        transformed_df.show(truncate=False)
        print(f"Filtered row count: {transformed_df.count()}")

        # Brief pause so you can inspect http://localhost:4040 before teardown
        time.sleep(5)
    finally:
        spark.stop()
        print("SparkSession stopped cleanly.")


if __name__ == "__main__":
    main()
