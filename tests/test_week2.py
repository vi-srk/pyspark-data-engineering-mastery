from pathlib import Path

from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import SparkSession
from pyspark.sql.types import DateType, DoubleType, IntegerType, StringType

from src.week2_io_parquet.main import (
    build_orders_df,
    get_orders_schema,
    sample_orders,
)


def test_orders_schema_contract():
    schema = get_orders_schema()
    assert schema.fieldNames() == [
        "order_id",
        "customer_name",
        "category",
        "amount",
        "order_date",
    ]
    assert isinstance(schema["order_id"].dataType, IntegerType)
    assert schema["order_id"].nullable is False
    assert isinstance(schema["customer_name"].dataType, StringType)
    assert isinstance(schema["amount"].dataType, DoubleType)
    assert isinstance(schema["order_date"].dataType, DateType)


def test_build_orders_df_and_parquet_round_trip(spark: SparkSession, tmp_path: Path):
    schema = get_orders_schema()
    df = build_orders_df(spark, sample_orders(), schema=schema).coalesce(1)

    assert df.count() == 6
    assert df.rdd.getNumPartitions() == 1

    parquet_dir = tmp_path / "orders_parquet"
    df.write.mode("overwrite").parquet(str(parquet_dir))

    read_back_df = spark.read.parquet(str(parquet_dir))
    assert_df_equality(df, read_back_df, ignore_nullable=True)
