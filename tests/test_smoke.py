from pyspark.sql import SparkSession


def test_spark_session_starts():
    spark = SparkSession.builder.master("local[1]").appName("ci-smoke-test").getOrCreate()
    df = spark.range(5)
    assert df.count() == 5
    spark.stop()
