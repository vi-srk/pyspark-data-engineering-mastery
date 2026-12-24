from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import SparkSession

from src.week1_architecture.main import classify_orders


def test_classify_orders(spark: SparkSession):
    input_data = [
        ("evt-1", "US", 120.0),
        ("evt-2", "IN", 45.0),   # Should be filtered out (< 50.0)
        ("evt-3", "CA", 500.0),  # Boundary check -> large
        ("evt-4", "DE", 50.0),   # Boundary check -> medium
    ]
    input_df = spark.createDataFrame(input_data, ["event_id", "country", "amount"])

    result_df = classify_orders(input_df)

    expected_data = [
        ("evt-1", "US", 120.0, "medium"),
        ("evt-3", "CA", 500.0, "large"),
        ("evt-4", "DE", 50.0, "medium"),
    ]
    expected_df = spark.createDataFrame(
        expected_data, ["event_id", "country", "amount", "order_size"]
    )

    assert_df_equality(result_df, expected_df, ignore_nullable=True)
