# Databricks notebook source
# MAGIC %md
# MAGIC # Orders ETL Pipeline with File Logging
# MAGIC
# MAGIC This notebook runs a small batch ETL pipeline over a CSV file in a Unity
# MAGIC Catalog Volume, using only the Python standard library.
# MAGIC
# MAGIC | Stage | What happens |
# MAGIC |---|---|
# MAGIC | **Logging setup** | Create a timestamped log file for this run |
# MAGIC | **Extract** | Read `orders.csv` into a list of dictionaries |
# MAGIC | **Validate** | Apply data-quality rules; split good and bad rows |
# MAGIC | **Transform** | Standardize product names, calculate totals, add audit columns |
# MAGIC | **Load** | Write curated rows and quarantined rows to separate CSV files |
# MAGIC | **Summarize** | Log the counts and display the log file |
# MAGIC
# MAGIC **Pattern to notice:** bad rows do not stop the pipeline. They are logged and
# MAGIC saved to a quarantine file with the reason, while unexpected failures (for
# MAGIC example, a missing source file) are logged with a traceback and re-raised so
# MAGIC the Databricks job is marked as failed.
# MAGIC
# MAGIC **Prerequisite:** the Volume `/Volumes/workspace/default/mydefaultvolume`
# MAGIC must exist and your identity must be able to read and write it. Change the
# MAGIC paths in the configuration cell if your Volume differs.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Imports and configuration
# MAGIC
# MAGIC All locations are defined in one place so they are easy to change. `Path`
# MAGIC objects are used instead of plain strings because they make joining paths and
# MAGIC creating folders safer and more readable.

# COMMAND ----------

import csv
import logging
from pathlib import Path
from datetime import datetime

# Base location of the Volume; every input, output, and log path is built from it.
volume_root = Path("/Volumes/workspace/default/mydefaultvolume")

log_dir = volume_root / "logs"
source_file = volume_root / "input" / "orders.csv"
target_file = volume_root / "output" / "curated_orders.csv"
quarantine_file = volume_root / "output" / "quarantine_orders.csv"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 (optional): Create sample input data
# MAGIC
# MAGIC Run this cell only if `orders.csv` does not exist yet. It creates a small file
# MAGIC containing both valid rows and rows that break the data-quality rules, so you
# MAGIC can see the quarantine behavior:
# MAGIC
# MAGIC - `1002` has no `customer_id`
# MAGIC - `1003` has a quantity of `0`
# MAGIC - `1004` has a non-numeric unit price
# MAGIC - `1005` has a negative unit price
# MAGIC
# MAGIC It never overwrites an existing input file.

# COMMAND ----------

sample_rows = [
    {"order_id": "1001", "customer_id": "C01", "product_name": "  laptop ", "quantity": "2", "unit_price": "750.00"},
    {"order_id": "1002", "customer_id": "", "product_name": "mouse", "quantity": "1", "unit_price": "20.00"},
    {"order_id": "1003", "customer_id": "C03", "product_name": "keyboard", "quantity": "0", "unit_price": "45.00"},
    {"order_id": "1004", "customer_id": "C04", "product_name": "monitor", "quantity": "1", "unit_price": "abc"},
    {"order_id": "1005", "customer_id": "C05", "product_name": "cable", "quantity": "3", "unit_price": "-5.00"},
    {"order_id": "1006", "customer_id": "C06", "product_name": " desk lamp", "quantity": "4", "unit_price": "12.50"},
]

if source_file.exists():
    print(f"Input already exists, not overwritten: {source_file}")
else:
    source_file.parent.mkdir(parents=True, exist_ok=True)
    with open(source_file, "w", newline="", encoding="utf-8") as sample_file:
        writer = csv.DictWriter(sample_file, fieldnames=sample_rows[0].keys())
        writer.writeheader()
        writer.writerows(sample_rows)
    print(f"Sample input created: {source_file}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Logging setup
# MAGIC
# MAGIC Each run gets a unique **run ID** and its own log file, so you can trace every
# MAGIC message back to one execution.
# MAGIC
# MAGIC - A *named logger* (`orders_pipeline`) is used instead of the root logger, so
# MAGIC   this notebook's settings do not interfere with other libraries.
# MAGIC - `propagate = False` stops messages being duplicated through the root logger.
# MAGIC - Existing handlers are removed first. Without this, re-running the cell in
# MAGIC   the same session would attach another handler and write every line twice.
# MAGIC - The format records time, severity, and message. `%(levelname)-8s` pads the
# MAGIC   level so the columns line up.

# COMMAND ----------

# Unique identifier for this execution; also stored on each curated row for lineage.
run_id = datetime.now().strftime("%Y%m%d_%H%M%S")

# Create the log folder if needed; exist_ok avoids an error when it already exists.
log_dir.mkdir(parents=True, exist_ok=True)

# The log file name includes a timestamp so runs never overwrite each other.
timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
log_path = log_dir / f"orders_pipeline_{timestamp}.log"

file_logger = logging.getLogger("orders_pipeline")
file_logger.setLevel(logging.INFO)  # INFO and above: DEBUG details are ignored
file_logger.propagate = False

# Remove and close handlers left by an earlier run of this cell.
for handler in file_logger.handlers[:]:
    file_logger.removeHandler(handler)
    handler.close()

file_handler = logging.FileHandler(log_path, encoding="utf-8")
file_handler.setFormatter(
    logging.Formatter("%(asctime)s | %(levelname)-8s | %(message)s")
)
file_logger.addHandler(file_handler)

print(f"Run ID: {run_id}")
print(f"Log file: {log_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Run the ETL pipeline
# MAGIC
# MAGIC The whole pipeline is wrapped in one `try / except / finally` block:
# MAGIC
# MAGIC - **`try`** runs extract, validate, transform, and load in order.
# MAGIC - **`except Exception`** logs the full traceback with `logger.exception` and
# MAGIC   then `raise`s, so the failure is not hidden and the job run fails.
# MAGIC - **`finally`** always flushes and closes the log file, even after a failure,
# MAGIC   so no log lines are lost and the file is not left open.
# MAGIC
# MAGIC Inside the validation loop there is a second, smaller `try / except`. It
# MAGIC handles *one bad row* without stopping the *whole batch*.
# MAGIC
# MAGIC **Note on money values:** `float` is used here to keep the example simple. For
# MAGIC production financial data, prefer `decimal.Decimal` to avoid rounding errors.

# COMMAND ----------

# Make sure the output folder exists before writing any files.
target_file.parent.mkdir(parents=True, exist_ok=True)

file_logger.info("Pipeline Started")
file_logger.info("Run Id=%s", run_id)

try:

    # ---------------------------------------------------------------
    # EXTRACT: read every CSV line into a dictionary keyed by column name.
    # newline="" is recommended by the csv module so line endings inside
    # quoted fields are handled correctly.
    # ---------------------------------------------------------------
    file_logger.info("Reading source file=%s", source_file)

    raw_orders = []

    with open(source_file, newline="", encoding="utf-8") as csvfile:
        reader = csv.DictReader(csvfile)
        for row in reader:
            raw_orders.append(row)

    file_logger.info("Records read=%d", len(raw_orders))

    # ---------------------------------------------------------------
    # VALIDATION: apply data-quality rules to each row.
    # Valid rows go to accepted_orders; invalid rows go to
    # quarantined_orders together with the reason they were rejected.
    # ---------------------------------------------------------------
    accepted_orders = []
    quarantined_orders = []

    file_logger.info("Starting data quality validation")

    for row in raw_orders:

        try:
            # Reading a required column raises KeyError if it is missing, and
            # int()/float() raise ValueError if the text is not a number.
            order_id = row["order_id"]
            customer_id = row["customer_id"]
            quantity = int(row["quantity"])
            unit_price = float(row["unit_price"])

            # Business rules; each failure raises an explanatory ValueError.
            if not customer_id:
                raise ValueError("Customer Id Missing")

            if quantity <= 0:
                raise ValueError("Invalid Quantity")

            if unit_price <= 0:
                raise ValueError("Invalid Unit Price")

            accepted_orders.append(row)

        except Exception as ex:
            # Keep the original data and add why it failed, so it can be
            # corrected and reprocessed later.
            row["error_reason"] = str(ex)
            quarantined_orders.append(row)

            # WARNING (not ERROR): the batch continues, but someone should know.
            file_logger.warning(
                "Rejected order_id=%s reason=%s", row.get("order_id"), str(ex)
            )

    file_logger.info("Accepted records=%d", len(accepted_orders))
    file_logger.info("Rejected records=%d", len(quarantined_orders))

    # ---------------------------------------------------------------
    # TRANSFORMATION: standardize and enrich only the accepted rows.
    # ---------------------------------------------------------------
    file_logger.info("Starting transformations")

    for row in accepted_orders:

        # Remove surrounding spaces and use consistent upper case.
        row["product_name"] = row["product_name"].strip().upper()

        # Derived business value: quantity times unit price.
        row["total_amount"] = int(row["quantity"]) * float(row["unit_price"])

        # Audit columns: when the row was loaded and by which run.
        row["load_timestamp"] = datetime.now().isoformat()
        row["run_id"] = run_id

    file_logger.info("Transformation completed")

    # ---------------------------------------------------------------
    # LOAD CURATED DATA: write the good rows. The CSV header comes from
    # the first row's keys, including the columns added in transformation.
    # "w" mode replaces the file, so a rerun produces the same output
    # instead of appending duplicates.
    # ---------------------------------------------------------------
    file_logger.info("Writing accepted records to target")

    if accepted_orders:
        with open(target_file, "w", newline="", encoding="utf-8") as outfile:
            writer = csv.DictWriter(outfile, fieldnames=accepted_orders[0].keys())
            writer.writeheader()
            writer.writerows(accepted_orders)

    file_logger.info("Loaded accepted records=%d", len(accepted_orders))

    # ---------------------------------------------------------------
    # LOAD QUARANTINE DATA: write rejected rows (with error_reason) to
    # a separate file so they can be reviewed without blocking the load.
    # ---------------------------------------------------------------
    if quarantined_orders:
        file_logger.info("Writing rejected records to quarantine")

        with open(quarantine_file, "w", newline="", encoding="utf-8") as outfile:
            writer = csv.DictWriter(
                outfile, fieldnames=quarantined_orders[0].keys()
            )
            writer.writeheader()
            writer.writerows(quarantined_orders)

        file_logger.info("Quarantined records=%d", len(quarantined_orders))

    # ---------------------------------------------------------------
    # PIPELINE SUMMARY: one line with the key counts, easy to search and
    # to compare against previous runs.
    # ---------------------------------------------------------------
    file_logger.info(
        "Batch completed | run_id=%s | read=%d | accepted=%d | quarantined=%d",
        run_id,
        len(raw_orders),
        len(accepted_orders),
        len(quarantined_orders),
    )

    file_logger.info("Pipeline Completed Successfully")

except Exception as ex:
    # exception() logs at ERROR level and includes the traceback.
    file_logger.exception("Pipeline Failed: %s", str(ex))
    # Re-raise so Databricks marks the notebook/job run as failed.
    raise

finally:
    # Always runs: write buffered log lines and release the file.
    file_handler.flush()
    file_logger.removeHandler(file_handler)
    file_handler.close()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Review the run log
# MAGIC
# MAGIC The log shows each stage in order, the reason for each rejected order, and
# MAGIC the final counts. For the sample data you should see four rejected orders and
# MAGIC two accepted orders.

# COMMAND ----------

print(log_path.read_text(encoding="utf-8"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Inspect the output files
# MAGIC
# MAGIC Confirm what was written: curated rows include `total_amount`, `load_timestamp`
# MAGIC and `run_id`; quarantined rows include `error_reason`.

# COMMAND ----------

print("Curated orders:")
print(target_file.read_text(encoding="utf-8"))

if quarantine_file.exists():
    print("Quarantined orders:")
    print(quarantine_file.read_text(encoding="utf-8"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key takeaways and production notes
# MAGIC
# MAGIC 1. **Separate stages** (extract, validate, transform, load) make failures easy
# MAGIC    to locate and logs easy to read.
# MAGIC 2. **Quarantine bad data** instead of dropping it silently or failing the whole
# MAGIC    batch because of one row.
# MAGIC 3. **Log counts at every stage** (read, accepted, rejected, loaded) so
# MAGIC    unusual changes can be noticed.
# MAGIC 4. **Re-raise after logging** an unexpected failure so orchestration sees it.
# MAGIC 5. **Always clean up** handlers in `finally`.
# MAGIC 6. **Avoid sensitive data in logs.** This pipeline logs only order IDs and
# MAGIC    reasons, not full rows.
# MAGIC 7. **Next steps for scale:** the quarantine and curated files are overwritten
# MAGIC    each run. For large data, use Spark DataFrames or Delta tables, partition
# MAGIC    outputs by run date, and use `Decimal` for monetary amounts.
