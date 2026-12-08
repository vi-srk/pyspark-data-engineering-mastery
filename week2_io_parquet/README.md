# Week 2: I/O & Parquet — Explicit Schemas, Partitions & File Operations

This module focuses on **Week 2** of the PySpark Data Engineering Mastery curriculum: defining explicit schemas, inspecting and controlling partitions, understanding CSV vs. Parquet storage trade-offs, and navigating local file I/O on Windows.

## What's Inside This Folder

- `main.py` — Self-contained CLI script demonstrating explicit schema creation (`StructType` / `StructField`), DataFrame inspection, partition counts, and optional disk I/O.
- `week2_io_parquet.ipynb` — Interactive Jupyter notebook covering the same concepts step by step, including `.repartition()`, `.coalesce()`, and a toggle for local file writes.
- `README.md` — Module guide, code walkthrough, and Windows troubleshooting notes.

## How the Code Works

### 1. Creating a `SparkSession` (`create_spark_session`)
- Configures a local Spark driver and executors using `.master("local[*]")` so Spark can use available CPU cores/threads on your machine.
- Sets `spark.sql.shuffle.partitions` to `"4"` to keep shuffle partition counts small and predictable for local learning.
- Explicitly sets `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` (plus the corresponding `spark.pyspark.*` configs) to `sys.executable` so Spark workers use the exact Python interpreter running your script or notebook.

### 2. Defining an Explicit Schema (`get_orders_schema`)
- Builds a `StructType` made up of `StructField` definitions (`order_id`, `customer_name`, `category`, `amount`, `order_date`) with explicit data types (`IntegerType`, `StringType`, `DoubleType`, `DateType`) and nullability (`nullable=False` on `order_id`, `nullable=True` on optional fields).
- **Why explicit schemas matter:** Relying on `inferSchema=True` adds an extra scan over input data, can guess unintended types (such as altering numeric IDs or misclassifying dates/strings), and makes pipelines more fragile when new data arrives.

### 3. Inspecting Rows & Partitions (`main`)
- Creates a DataFrame from sample order tuples using `spark.createDataFrame(rows, schema=schema)`.
- Calls `df.printSchema()` to verify column names, types, and nullability.
- Calls `df.rdd.getNumPartitions()` to see how many partitions Spark created initially. On a multi-core machine with `local[*]`, a small dataset can start with many partitions (such as `16`), meaning most partitions are empty—an important reminder when thinking about output part files and small-file overhead.
- Uses `df.show(truncate=False)` and `df.count()` to trigger actions and inspect the records, inside a `try ... finally: spark.stop()` block so the `SparkSession` shuts down cleanly.

### 4. CSV vs. Parquet & Partitioning Concepts
- **CSV (row-based text):** Stores records row by row as plain text without embedded type metadata. Reading even one column still requires parsing full rows, and types must be parsed or cast carefully.
- **Parquet (columnar binary):** Stores data column by column in compressed blocks with column statistics, enabling **column pruning** (reading only needed columns) and **predicate pushdown** (skipping row groups that do not match filter conditions). Partitioning datasets on disk (such as by date or category) further supports **partition pruning**.

## Running the Code

From the repository root (`pyspark-data-engineering-mastery`):

```powershell
uv run python week2_io_parquet/main.py
```

Or open `week2_io_parquet/week2_io_parquet.ipynb` in VS Code / Jupyter and run the cells interactively.

## Windows Troubleshooting

### 1. `Python worker failed to connect back` / `Python was not found`
- **Cause:** Windows App Execution Aliases (`python.exe` and `python3.exe`) can intercept Python worker calls instead of using your virtual environment's Python executable.
- **Fix:**
  1. Open **Windows Settings** $\rightarrow$ **Apps** $\rightarrow$ **Advanced app settings** $\rightarrow$ **App execution aliases**.
  2. Turn **Off** **App Installer** (`python.exe` and `python3.exe`).
  3. Bind `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` to `sys.executable` inside `create_spark_session()`.

### 2. `java.lang.UnsatisfiedLinkError: NativeIO$Windows.access0` During File Writes
- **Cause:** Writing files via Spark's Hadoop committer on Windows calls native Windows filesystem routines (`NativeIO$Windows.access0`) that expect compatible `winutils.exe` and `hadoop.dll` binaries (along with required Visual C++ runtime libraries) in `%HADOOP_HOME%\bin` on `PATH`. Mismatched native binaries against newer PySpark/Hadoop builds can still fail during job commit or `_temporary` file cleanup.
- **Fix:**
  - Set `HADOOP_HOME` (for example `C:\hadoop`) and add `%HADOOP_HOME%\bin` to `PATH`, then restart your terminal.
  - To keep learning schemas, partitions, and DataFrame transformations on Windows without getting stuck on local Hadoop committer errors, keep file writes disabled (commented out in `main.py` or `ENABLE_LOCAL_FILE_WRITES = False` in the notebook).

### 3. Interrupted Jobs or Lingering Processes on Windows
- **Cause:** Canceling or hitting an error mid-write on Windows can occasionally leave partial `_temporary` directories or child processes behind.
- **Fix:** Remove any leftover `week2_io_parquet\output` directory before re-running, and keep `spark.stop()` inside a `finally` block.