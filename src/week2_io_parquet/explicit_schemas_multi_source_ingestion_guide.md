# Explicit Schemas & Multi-Source Ingestion in PySpark

When learning PySpark, examples often start by passing sample Python rows into `spark.createDataFrame(rows, schema=schema)`. In production data engineering pipelines, however, data arrives from many external systems—CSV drops, nested JSON APIs, Kafka event streams, relational databases, and existing Parquet lakes.

This guide explains **how explicit schemas (`StructType` and `StructField`) translate from local toy datasets into real-world ingestion pipelines**, when you must define a schema upfront, and how engineers standardize multiple data sources cleanly.

---

## 1. Why Explicit Schemas Matter in Production Pipelines

In PySpark, a schema is a **`StructType`** containing an ordered list of **`StructField`** definitions. Each field defines three things:

1. **Column Name** (e.g., `"order_id"`)
2. **Data Type** (e.g., `IntegerType()`, `DoubleType()`, `DateType()`)
3. **Nullability** (`nullable=False` vs. `nullable=True`)

### Why Avoid `inferSchema=True` in Production?

Relying on Spark to guess schemas (`inferSchema=True`) introduces three major risks in real pipelines:

* **Extra Data Scan (Performance Cost):** To infer types from CSV or JSON, Spark must read the input data twice—once to inspect values and guess types, and a second time to load the DataFrame. On multi-gigabyte or terabyte datasets, that extra pass wastes compute and time.
* **Silent Type Corruption:** A column of customer or postal codes like `"00421"` looks like a number to `inferSchema=True`, turning it into an integer `421` and permanently stripping the leading zeros.
* **Batch-to-Batch Schema Drift:** If Monday's file has `amount` as `100` (all whole numbers) and Tuesday's file has `100.50`, inferred schemas can flip between `LongType` and `DoubleType`, breaking downstream joins, unions, or table writes.

> **Important Nuance on `nullable=False`:** Setting `nullable=False` in a `StructField` acts as metadata and a contract for Spark's Catalyst optimizer—it is **not** a strict database constraint that automatically rejects `null` values on `createDataFrame`. Production pipelines still pair explicit schemas with explicit null checks or data quality rules.

---

## 2. How Schemas Apply Across Real Data Sources

You do not treat every data source the same way. Whether you define a schema upfront depends on whether the source format carries its own type metadata:

| Data Source / Format | Embedded Schema Metadata? | Define `StructType` in Advance? | Standard PySpark Ingestion Pattern |
| :--- | :--- | :--- | :--- |
| **CSV / TSV / Plain Text** | **No** (all values are plain text) | **Yes — Always** | `spark.read.schema(schema).option("header", True).csv(path)` |
| **JSON Files** | **Partial** (self-describing keys, but types can shift across records) | **Yes — Recommended** | `spark.read.schema(schema).json(path)` |
| **APIs / Kafka / Event Streams** | **No** (typically raw JSON strings or bytes) | **Yes — Required to parse** | `df.select(from_json(col("value"), schema).alias("data"))` |
| **Parquet / ORC / Avro** | **Yes** (stored in file footer/header) | **Optional** (use for strict contracts or column subsets) | `spark.read.parquet(path)` + `.select(...)` / `.cast(...)` |
| **Relational Databases (JDBC)** | **Yes** (database catalog types) | **Optional** (map/cast into a target contract downstream) | `spark.read.jdbc(...)` + standardize to target schema |

---

## 3. Multi-Source Ingestion: The Bronze $\rightarrow$ Silver Pattern

In real pipelines, you rarely ingest data from five different vendors directly into a final analytics table in one step. Instead, data engineers separate **raw ingestion** from **typed standardization**:

1. **Bronze Layer (Raw Landing):**
   * Capture data from each source (`Source A: CSV`, `Source B: JSON API`, `Source C: Postgres`) with minimal transformation so raw data is preserved for auditing and replay.
   * For semi-structured streams or messy APIs, teams often store the raw string payload alongside ingestion metadata (`ingested_at`, `source_system`).
2. **Silver Layer (Cleaned, Typed & Standardized):**
   * Apply each source's explicit `StructType` schema to parse and validate incoming fields.
   * Rename columns, standardize units/currencies, cast types (`DecimalType`, `DateType`, `TimestampType`), and route malformed/null rows to a quarantine table rather than crashing the entire job.
   * Merge standardized sources into a single **canonical target schema** stored as **Parquet** (or an open table format like Delta Lake / Apache Iceberg).

```text
[Source A: CSV Drops]  ──(Source A StructType)──┐
                                                  ├──► Standardize & Cast ──► [Canonical Parquet Table]
[Source B: JSON API]   ──(from_json + StructType)─┘
```

---

## 4. Runnable PySpark Patterns

Notice how the exact same `get_orders_schema()` pattern from `week2_io_parquet/main.py` extends directly to external file and JSON sources:

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


def get_orders_schema() -> StructType:
    """Reusable explicit schema contract for incoming order data."""
    return StructType(
        [
            StructField("order_id", IntegerType(), nullable=False),
            StructField("customer_name", StringType(), nullable=True),
            StructField("category", StringType(), nullable=True),
            StructField("amount", DoubleType(), nullable=True),
            StructField("order_date", DateType(), nullable=True),
        ]
    )


def read_sources_examples(spark: SparkSession) -> None:
    orders_schema = get_orders_schema()

    # 1. Reading CSV with an explicit schema (no inferSchema scan)
    csv_df = (
        spark.read.schema(orders_schema)
        .option("header", True)
        .option("mode", "PERMISSIVE")
        .csv("data/raw/orders_csv/")
    )

    # 2. Reading JSON files with an explicit schema
    json_df = spark.read.schema(orders_schema).json("data/raw/orders_json/")

    # 3. Parsing raw JSON strings (e.g., from Kafka or a REST API landing table)
    raw_events_df = spark.createDataFrame(
        [
            ('{"order_id": 201, "customer_name": "Priya Nair", "category": "Books", "amount": 34.50, "order_date": "2026-10-10"}',),
        ],
        schema=["raw_payload"],
    )

    parsed_events_df = raw_events_df.select(
        F.from_json(F.col("raw_payload"), orders_schema).alias("order")
    ).select("order.*")

    # 4. Reading Parquet (schema is already embedded in Parquet metadata)
    parquet_df = spark.read.parquet("data/curated/orders_parquet/")
```

---

## 5. Key Takeaways for New Data Engineers

* **Define schemas at the boundary:** Always enforce a `StructType` where raw text or JSON first enters typed processing.
* **Keep schemas modular:** Store reusable schema functions (like `get_orders_schema()`) in a dedicated module so both batch jobs and tests share the same data contract.
* **Use `PERMISSIVE` mode + null checks:** When parsing external CSV or JSON, `PERMISSIVE` mode turns unparseable fields into `null` instead of aborting the whole job—letting you filter, log, or quarantine bad records cleanly.
* **Land curated datasets in Parquet:** Once raw inputs are validated against your explicit schema, writing to Parquet preserves those column types, compresses storage, and unlocks column pruning and predicate pushdown for all downstream readers.