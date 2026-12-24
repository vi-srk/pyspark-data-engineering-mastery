# Week 2: I/O & Parquet — Explicit Schemas, Partitions & File Operations

Welcome to **Week 2** of the PySpark Data Engineering Mastery curriculum! In Week 1, you set up your local Spark environment and saw how Spark coordinates work. In Week 2, we focus on **how data enters, moves through, and lands on disk** in a data pipeline—specifically contrasting brittle, row-based text files (like CSV) with typed, columnar storage (like Parquet).

## Core Concepts You Will Learn

- **Explicit Schemas (`StructType` & `StructField`):** Why production pipelines define column names, data types, and nullability upfront instead of relying on `inferSchema=True`—preventing silent type bugs, unexpected nulls, and extra scans over your data.
- **Partitions & Parallelism (`getNumPartitions()`):** How Spark splits data into partitions for parallel processing, why a small dataset on a multi-core machine can end up with many mostly empty partitions, and how partitions relate to output files when writing data.
- **Row-Based vs. Columnar Storage (CSV vs. Parquet):** Why CSV is human-readable but slow and lossy for analytics, and how Parquet's columnar layout, compression, and metadata enable faster reads through column pruning and predicate pushdown.
- **Real-World Local I/O on Windows:** How Spark interacts with the local filesystem and Hadoop native binaries (`winutils.exe` / `hadoop.dll`, `HADOOP_HOME`) on Windows, and how to keep learning safely even before local file commits are configured.

## What You Will Achieve in Week 2

By the end of this module, you will be able to:

1. Build a local `SparkSession` bound cleanly to your active Python environment.
2. Construct an explicit `StructType` schema with typed `StructField` definitions and validate a DataFrame's schema, rows, and partition count.
3. Explain the trade-offs between CSV and Parquet and how partition counts affect output file layout.
4. Run the Week 2 script (`main.py`) and notebook (`week2_io_parquet.ipynb`) locally and troubleshoot common Windows environment hurdles.

## What's Inside This Folder

- `main.py` — Self-contained CLI script demonstrating explicit schema creation (`StructType` / `StructField`), DataFrame inspection, partition counts, and optional disk I/O.
- `week2_io_parquet.ipynb` — Interactive Jupyter notebook covering the same concepts step by step, including `.repartition()`, `.coalesce()`, and a toggle for local file writes.
- `README.md` — Module guide, code walkthrough, and Windows troubleshooting notes.
- `explicit_schemas_multi_source_ingestion_guide.md` — Standalone guide on applying `StructType` schemas across CSV, JSON, APIs/Kafka, Parquet, and JDBC sources (Bronze -> Silver pattern).

## How the Code Works

1. **Creating a `SparkSession` (`create_spark_session`)**
    - Configures a local Spark driver and executors using `.master("local[*]")` so Spark can use available CPU cores/threads on your machine.
    - Sets `spark.sql.shuffle.partitions` to `"4"` to keep shuffle partition counts small and predictable for local learning.
    - Explicitly sets `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` (plus the corresponding `spark.pyspark.*` configs) to `sys.executable` so Spark workers use the exact Python interpreter running your script or notebook.
2. **Defining an Explicit Schema (`get_orders_schema`)**
    - Builds a `StructType` made up of `StructField` definitions (`order_id`, `customer_name`, `category`, `amount`, `order_date`) with explicit data types (`IntegerType`, `StringType`, `DoubleType`, `DateType`) and nullability (`nullable=False` on `order_id`, `nullable=True` on optional fields).
    - **Why explicit schemas matter:** Relying on `inferSchema=True` adds an extra scan over input data, can guess unintended types (such as altering numeric IDs or misclassifying dates/strings), and makes pipelines more fragile when new data arrives.
3. **Inspecting Rows & Partitions (`main`)**
    - Creates a DataFrame from sample order tuples using `spark.createDataFrame(rows, schema=schema)`.
    - Calls `df.printSchema()` to verify column names, types, and nullability.
    - Calls `df.rdd.getNumPartitions()` to see how many partitions Spark created initially. On a multi-core machine with `local[*]`, a small dataset can start with many partitions (such as `16`), meaning most partitions are empty—an important reminder when thinking about output part files and small-file overhead.
    - Uses `df.show(truncate=False)` and `df.count()` to trigger actions and inspect the records, inside a `try ... finally: spark.stop()` block so the `SparkSession` shuts down cleanly.
4. **CSV vs. Parquet & Partitioning Concepts**
    - **CSV (row-based text):** Stores records row by row as plain text without embedded type metadata. Reading even one column still requires parsing full rows, and types must be parsed or cast carefully.
    - **Parquet (columnar binary):** Stores data column by column in compressed blocks with column statistics, enabling column pruning (reading only needed columns) and predicate pushdown (skipping row groups that do not match filter conditions). Partitioning datasets on disk (such as by date or category) further supports partition pruning.

## Running the Code

From the repository root (`pyspark-data-engineering-mastery`):

    uv run python -m src.week2_io_parquet.main

Or open `src/week2_io_parquet/week2_io_parquet.ipynb` in VS Code / Jupyter and run the cells interactively.

## Windows Troubleshooting

1. **Python worker failed to connect back / Python was not found**
    - **Cause:** Windows App Execution Aliases (`python.exe` and `python3.exe`) can intercept Python worker calls instead of using your virtual environment's Python executable.
    - **Fix:**
        - Open Windows Settings -> Apps -> Advanced app settings -> App execution aliases.
        - Turn Off App Installer (`python.exe` and `python3.exe`).
        - Bind `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` to `sys.executable` inside `create_spark_session()`.
2. **`java.lang.UnsatisfiedLinkError: NativeIO$Windows.access0` During File Writes** - **Cause:** Writing files via Spark's Hadoop committer on Windows calls native Windows filesystem routines (`NativeIO$Windows.access0`) that expect compatible `winutils.exe` and `hadoop.dll` binaries (along with required Visual C++ runtime libraries) in `%HADOOP_HOME%\bin` on `PATH`. Mismatched native binaries against newer PySpark/Hadoop builds can still fail during job commit or `_temporary` file cleanup.
    - **Fix:**
        - Set `HADOOP_HOME` (for example `C:\hadoop`) and add `%HADOOP_HOME%\bin` to `PATH`, then restart your terminal.
        - To keep learning schemas, partitions, and DataFrame transformations on Windows without getting stuck on local Hadoop committer errors, keep file writes disabled (commented out in `main.py` or `ENABLE_LOCAL_FILE_WRITES = False` in the notebook).
3. **Interrupted Jobs or Lingering Processes on Windows**
    - **Cause:** Canceling or hitting an error mid-write on Windows can occasionally leave partial `_temporary` directories or child processes behind.
    - **Fix:** Remove any leftover `week2_io_parquet\output` directory (`rmdir /s /q src\week2_io_parquet\output`) before re-running, and keep `spark.stop()` inside a `finally` block.