import os
import sys
import time
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, when


def create_spark_session(app_name: str = "Week1-Spark-Architecture") -> SparkSession:
    """Create and return a local SparkSession bound to the active Python executable."""
    python_exe = sys.executable
    os.environ.setdefault("PYSPARK_PYTHON", python_exe)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", python_exe)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.pyspark.python", python_exe)
        .config("spark.pyspark.driver.python", python_exe)
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def classify_orders(df: DataFrame, min_amount: float = 50.0, large_threshold: float = 500.0) -> DataFrame:
    """Pure transformation: filter qualifying orders and bucket order_size."""
    return (
        df.filter(col("amount") >= min_amount)
        .withColumn(
            "order_size",
            when(col("amount") >= large_threshold, "large").otherwise("medium"),
        )
        .select("event_id", "country", "amount", "order_size")
    )


def demonstrate_lazy_evaluation(spark: SparkSession) -> None:
    """Show that transformations build a plan without running until an action is called."""
    sample_rows = [
        ("evt-1", "US", 120.0),
        ("evt-2", "IN", 45.0),
        ("evt-3", "CA", 650.0),
        ("evt-4", "US", 15.0),
        ("evt-5", "DE", 980.0),
    ]
    df = spark.createDataFrame(sample_rows, ["event_id", "country", "amount"])
    transformed_df = classify_orders(df)

    print("\n--- Execution Plan ---")
    transformed_df.explain(mode="simple")

    print("\n--- Action: show() triggers execution ---")
    transformed_df.show(truncate=False)

    print(f"Raw row count: {df.count()}")
    print(f"Filtered row count (Action: count()): {transformed_df.count()}")


def main() -> None:
    spark = create_spark_session()
    try:
        print(f"Spark Version: {spark.version}")
        print("Spark UI available at: http://localhost:4040")
        demonstrate_lazy_evaluation(spark)

        print("\nSleeping 15 seconds so you can inspect http://localhost:4040...")
        time.sleep(15)
    finally:
        spark.stop()
        print("SparkSession stopped cleanly.")


if __name__ == "__main__":
    main()