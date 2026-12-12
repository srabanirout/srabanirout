"""
PySpark batch job for Dataproc Serverless.

For every CSV waiting under gs://<bucket>/<source_prefix>:
    1. validate the header against the configured schema
    2. read it with Spark, trim / type-cast every column, fail on unparseable values
    3. write it to its own BigQuery staging table (spark-bigquery connector)
    4. analyse duplicates, MERGE into the consolidated table, collect sales stats
    5. archive the file in GCS (copy, then delete the source)
    6. write one audit row and one metadata row per file

At the end a JSON run summary is written to GCS (summary_uri). The orchestrating
DAG reads it to build the completion email. The job exits non-zero when any file
failed, so the Dataproc batch itself shows FAILED.

Configuration comes from (first match wins):
    --config-b64 <base64 JSON>   passed by the DAG on every run
    no argument                  DEFAULT_CONFIG below, so the batch can also be started by hand
                                 from the console / gcloud, without any extra config file
Optional overrides: --project-id=..., --dataset-id=..., --bq-location=...
"""

import argparse
import base64
import json
import logging
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from google.cloud import bigquery, storage
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

# Default settings for hand-started batches (no --config-b64). The DAG always passes its own
# settings from config_sravani.yaml, so keep these values in sync with that file.
DEFAULT_CONFIG = {   'project_id': 'helpful-cosine-398010',
    'dataset_id': 'event_based_trigger_sravani',
    'location': 'us-east4',
    'bucket': 'event-based-trigger-sravani',
    'source_prefix': 'source-files/',
    'archive_prefix': 'archive/',
    'timezone': 'Asia/Kolkata',
    'target_table': 'processed_sales_data',
    'audit_table': 'audit_table',
    'metadata_table': 'metadata_table',
    'source_table_prefix': '',
    'source_schema': [   {'name': 'Transaction_ID', 'type': 'STRING'},
                         {'name': 'Date', 'type': 'DATE'},
                         {'name': 'Time', 'type': 'TIME'},
                         {'name': 'Store_ID', 'type': 'STRING'},
                         {'name': 'Store_Location', 'type': 'STRING'},
                         {'name': 'Product_ID', 'type': 'STRING'},
                         {'name': 'Product_Name', 'type': 'STRING'},
                         {'name': 'Category', 'type': 'STRING'},
                         {'name': 'Quantity', 'type': 'INT64'},
                         {'name': 'Unit_Price', 'type': 'NUMERIC'},
                         {'name': 'Discount_Percent', 'type': 'NUMERIC'},
                         {'name': 'Total_Amount', 'type': 'NUMERIC'},
                         {'name': 'Payment_Method', 'type': 'STRING'},
                         {'name': 'Customer_Type', 'type': 'STRING'},
                         {'name': 'Cashier_ID', 'type': 'STRING'}],
    'temp_bucket': 'event-based-trigger-sravani',
    'summary_prefix': 'dataproc/summaries/',
    'pipeline_name': 'gcs_sales_csv_to_bigquery_dataproc_sravani'}


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def to_float(value):
    return float(value) if value is not None else None


class SalesJob:
    def __init__(self, cfg: dict, spark: SparkSession):
        self.cfg = cfg
        self.spark = spark
        self.project = cfg["project_id"]
        self.location = cfg.get("location", "US")
        self.dataset_fqn = f"{self.project}.{cfg['dataset_id']}"
        self.target_fqn = f"{self.dataset_fqn}.{cfg['target_table']}"
        self.audit_fqn = f"{self.dataset_fqn}.{cfg['audit_table']}"
        self.metadata_fqn = f"{self.dataset_fqn}.{cfg['metadata_table']}"
        self.bucket_name = cfg["bucket"]
        self.source_prefix = cfg["source_prefix"]
        self.archive_prefix = cfg["archive_prefix"]
        self.schema = cfg["source_schema"]
        self.expected_columns = [field["name"] for field in self.schema]
        self.change_types = cfg.get("change_types", {}) or {}
        self.run_id = cfg["run_id"]

        try:
            self.tz = ZoneInfo(cfg.get("timezone", "UTC"))
        except Exception:  # noqa: BLE001
            self.tz = timezone.utc

        self.bq = bigquery.Client(project=self.project)
        self.gcs = storage.Client(project=self.project)
        self.bucket = self.gcs.bucket(self.bucket_name)

    # ------------------------------------------------------------------ #
    # helpers
    # ------------------------------------------------------------------ #
    def safe_table_name(self, relative_path: str) -> str:
        import re
        stem = Path(relative_path).with_suffix("").as_posix().lower()
        name = re.sub(r"[^a-z0-9_]", "_", stem.replace("/", "_"))
        name = re.sub(r"_+", "_", name).strip("_")
        if not name:
            raise ValueError(f"Could not derive a BigQuery table name from: {relative_path}")
        if name[0].isdigit():
            name = f"file_{name}"
        return f"{self.cfg.get('source_table_prefix', '')}{name}"

    def list_source_blobs(self) -> list:
        blobs = self.gcs.list_blobs(self.bucket_name, prefix=self.source_prefix)
        csv_blobs = [b for b in blobs if not b.name.endswith("/") and b.name.lower().endswith(".csv")]
        csv_blobs.sort(key=lambda b: b.name)
        return csv_blobs

    def validate_header(self, object_name: str) -> None:
        import csv
        blob = self.bucket.blob(object_name)
        with blob.open("r", encoding="utf-8-sig", newline="") as handle:
            header = next(csv.reader(handle), None)
        if header is None:
            raise ValueError(f"CSV is empty: gs://{self.bucket_name}/{object_name}")
        actual = [c.strip() for c in header]
        if actual != self.expected_columns:
            raise ValueError(
                f"Unexpected CSV header in gs://{self.bucket_name}/{object_name}. "
                f"Expected {self.expected_columns}; received {actual}"
            )

    def append_rows(self, table_fqn: str, rows: list) -> None:
        """Audit logging must never break the job: failures are logged and swallowed."""
        try:
            job_config = bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
                write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            )
            self.bq.load_table_from_json(
                rows, table_fqn, job_config=job_config, location=self.location
            ).result()
        except Exception:  # noqa: BLE001
            logging.exception("Could not write %d row(s) to %s", len(rows), table_fqn)

    # ------------------------------------------------------------------ #
    # Spark: read, clean, type-cast, load to BigQuery staging
    # ------------------------------------------------------------------ #
    @staticmethod
    def typed_column(name: str, bq_type: str):
        """Return (typed column, 'value present but could not be converted' flag)."""
        trimmed = F.trim(F.col(name))
        raw = F.when(trimmed == "", F.lit(None)).otherwise(trimmed)
        kind = bq_type.upper()
        if kind == "STRING":
            value = raw
        elif kind == "DATE":
            value = F.to_date(raw, "yyyy-MM-dd")
        elif kind == "TIME":
            # Spark has no TIME type; keep a validated string, the MERGE casts it to TIME.
            value = F.when(raw.rlike(r"^\d{1,2}:\d{2}:\d{2}(\.\d{1,6})?$"), raw)
        elif kind in ("INT64", "INTEGER"):
            value = raw.cast("long")
        elif kind in ("NUMERIC", "DECIMAL"):
            value = raw.cast(DecimalType(38, 9))
        elif kind in ("FLOAT64", "FLOAT"):
            value = raw.cast("double")
        elif kind in ("BOOL", "BOOLEAN"):
            value = raw.cast("boolean")
        elif kind == "TIMESTAMP":
            value = raw.cast("timestamp")
        else:
            raise ValueError(f"Unsupported column type in source_schema: {bq_type}")
        return value.alias(name), (raw.isNotNull() & value.isNull())

    def load_file_to_staging(self, gcs_uri: str, staging_fqn: str) -> int:
        """Read one CSV with Spark and overwrite its BigQuery staging table. Returns the row count."""
        from pyspark.sql.types import StringType, StructField, StructType

        raw_schema = StructType([StructField(n, StringType(), True) for n in self.expected_columns])
        raw_df = (
            self.spark.read
            .option("header", "true")
            .option("quote", '"')
            .option("escape", '"')
            .option("multiLine", "true")
            .option("encoding", "UTF-8")
            .option("mode", "FAILFAST")
            .schema(raw_schema)
            .csv(gcs_uri)
        )

        typed_cols, bad_flags = [], []
        for field in self.schema:
            column, bad = self.typed_column(field["name"], field["type"])
            typed_cols.append(column)
            bad_flags.append(bad)

        any_bad = bad_flags[0]
        for flag in bad_flags[1:]:
            any_bad = any_bad | flag
        typed = raw_df.select(*typed_cols).withColumn("_bad", any_bad).cache()

        try:
            total_rows = typed.count()
            bad_rows = typed.filter(F.col("_bad")).count()
            if bad_rows:
                raise ValueError(
                    f"{bad_rows} row(s) contain values that cannot be converted to the "
                    f"configured column types in {gcs_uri}"
                )
            (
                typed.drop("_bad").write.format("bigquery")
                .option("table", staging_fqn)
                .option("parentProject", self.project)
                .option("temporaryGcsBucket", self.cfg["temp_bucket"])
                .option("createDisposition", "CREATE_IF_NEEDED")
                .mode("overwrite")
                .save()
            )
        finally:
            typed.unpersist()

        logging.info("Loaded %s rows from %s into %s", total_rows, gcs_uri, staging_fqn)
        return total_rows

    # ------------------------------------------------------------------ #
    # BigQuery SQL: duplicate analysis, MERGE, sales stats
    # ------------------------------------------------------------------ #
    def get_quality_stats(self, staging_fqn: str, source_file: str) -> dict:
        sql = f"""
        WITH src AS (
          SELECT NULLIF(TRIM(`Transaction_ID`), '') AS tid FROM `{staging_fqn}`
        ),
        ids AS (SELECT DISTINCT tid FROM src WHERE tid IS NOT NULL)
        SELECT
          (SELECT COUNT(*) FROM src) AS total_rows,
          (SELECT COUNTIF(tid IS NULL) FROM src) AS blank_id_rows,
          (SELECT COUNT(*) FROM ids) AS distinct_ids,
          (SELECT COUNT(tid) - COUNT(DISTINCT tid) FROM src) AS duplicate_rows,
          (SELECT COUNT(*) FROM ids AS i WHERE EXISTS (
              SELECT 1 FROM `{self.target_fqn}` AS t
              WHERE t.source_file = @source_file AND t.Transaction_ID = i.tid)) AS existing_same_file,
          (SELECT COUNT(*) FROM ids AS i WHERE EXISTS (
              SELECT 1 FROM `{self.target_fqn}` AS t
              WHERE t.source_file != @source_file AND t.Transaction_ID = i.tid)) AS existing_other_files
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("source_file", "STRING", source_file)]
        )
        row = list(self.bq.query(sql, job_config=job_config, location=self.location).result())[0]
        distinct_ids = int(row["distinct_ids"])
        existing_same = int(row["existing_same_file"])
        return {
            "total_rows": int(row["total_rows"]),
            "blank_id_rows": int(row["blank_id_rows"]),
            "distinct_ids": distinct_ids,
            "duplicate_rows": int(row["duplicate_rows"]),
            "rows_updated": existing_same,
            "rows_inserted": distinct_ids - existing_same,
            "cross_file_duplicate_ids": int(row["existing_other_files"]),
        }

    def get_business_stats(self, source_file: str) -> dict:
        sql = f"""
        SELECT SUM(net_amount) AS net_amount, SUM(gross_amount) AS gross_amount,
               SUM(discount_amount) AS discount_amount, MIN(`Date`) AS min_date,
               MAX(`Date`) AS max_date, COUNT(DISTINCT Store_ID) AS stores
        FROM `{self.target_fqn}` WHERE source_file = @source_file
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("source_file", "STRING", source_file)]
        )
        row = list(self.bq.query(sql, job_config=job_config, location=self.location).result())[0]
        return {
            "net_amount": to_float(row["net_amount"]),
            "gross_amount": to_float(row["gross_amount"]),
            "discount_amount": to_float(row["discount_amount"]),
            "min_date": str(row["min_date"]) if row["min_date"] else None,
            "max_date": str(row["max_date"]) if row["max_date"] else None,
            "stores": int(row["stores"] or 0),
        }

    def merge_into_target(self, staging_fqn: str, source_file: str) -> int:
        """
        Upsert on (source_file, Transaction_ID); safe to retry. Duplicate IDs inside a file
        are collapsed (latest Date/Time wins). Returns the rows inserted/updated.
        """
        source_file_sql = source_file.replace("'", "''")
        sql = f"""
        MERGE `{self.target_fqn}` AS T
        USING (
          SELECT
            NULLIF(TRIM(`Transaction_ID`), '') AS `Transaction_ID`,
            `Date`,
            CAST(`Time` AS TIME) AS `Time`,
            NULLIF(TRIM(`Store_ID`), '') AS `Store_ID`,
            NULLIF(TRIM(`Store_Location`), '') AS `Store_Location`,
            NULLIF(TRIM(`Product_ID`), '') AS `Product_ID`,
            NULLIF(TRIM(`Product_Name`), '') AS `Product_Name`,
            NULLIF(TRIM(`Category`), '') AS `Category`,
            `Quantity`,
            `Unit_Price`,
            `Discount_Percent`,
            `Total_Amount`,
            NULLIF(TRIM(`Payment_Method`), '') AS `Payment_Method`,
            NULLIF(TRIM(`Customer_Type`), '') AS `Customer_Type`,
            NULLIF(TRIM(`Cashier_ID`), '') AS `Cashier_ID`,
            DATETIME(`Date`, CAST(`Time` AS TIME)) AS transaction_datetime,
            CAST(`Quantity` AS NUMERIC) * `Unit_Price` AS gross_amount,
            (CAST(`Quantity` AS NUMERIC) * `Unit_Price`)
              * `Discount_Percent` / 100 AS discount_amount,
            `Total_Amount` AS net_amount,
            '{source_file_sql}' AS source_file,
            CURRENT_TIMESTAMP() AS processed_at
          FROM `{staging_fqn}`
          WHERE NULLIF(TRIM(`Transaction_ID`), '') IS NOT NULL
          QUALIFY ROW_NUMBER() OVER (
            PARTITION BY TRIM(`Transaction_ID`)
            ORDER BY `Date` DESC, `Time` DESC
          ) = 1
        ) AS S
        ON T.source_file = S.source_file
           AND T.Transaction_ID = S.Transaction_ID
        WHEN MATCHED THEN UPDATE SET
          T.Date = S.Date,
          T.Time = S.Time,
          T.Store_ID = S.Store_ID,
          T.Store_Location = S.Store_Location,
          T.Product_ID = S.Product_ID,
          T.Product_Name = S.Product_Name,
          T.Category = S.Category,
          T.Quantity = S.Quantity,
          T.Unit_Price = S.Unit_Price,
          T.Discount_Percent = S.Discount_Percent,
          T.Total_Amount = S.Total_Amount,
          T.Payment_Method = S.Payment_Method,
          T.Customer_Type = S.Customer_Type,
          T.Cashier_ID = S.Cashier_ID,
          T.transaction_datetime = S.transaction_datetime,
          T.gross_amount = S.gross_amount,
          T.discount_amount = S.discount_amount,
          T.net_amount = S.net_amount,
          T.processed_at = S.processed_at
        WHEN NOT MATCHED THEN INSERT (
          `Transaction_ID`, `Date`, `Time`, `Store_ID`, `Store_Location`,
          `Product_ID`, `Product_Name`, `Category`, `Quantity`, `Unit_Price`,
          `Discount_Percent`, `Total_Amount`, `Payment_Method`, `Customer_Type`,
          `Cashier_ID`, transaction_datetime, gross_amount, discount_amount,
          net_amount, source_file, processed_at
        ) VALUES (
          S.`Transaction_ID`, S.`Date`, S.`Time`, S.`Store_ID`, S.`Store_Location`,
          S.`Product_ID`, S.`Product_Name`, S.`Category`, S.`Quantity`, S.`Unit_Price`,
          S.`Discount_Percent`, S.`Total_Amount`, S.`Payment_Method`, S.`Customer_Type`,
          S.`Cashier_ID`, S.transaction_datetime, S.gross_amount, S.discount_amount,
          S.net_amount, S.source_file, S.processed_at
        )
        """
        query_job = self.bq.query(sql, location=self.location)
        query_job.result()
        return int(query_job.num_dml_affected_rows or 0)

    # ------------------------------------------------------------------ #
    # GCS archive
    # ------------------------------------------------------------------ #
    def archive_object(self, source_object: str, relative_path: str) -> str:
        """Copy to a dated archive path, then delete the source only after the copy completes."""
        run_date = datetime.now(self.tz).strftime("%Y/%m/%d")
        destination_object = f"{self.archive_prefix}{run_date}/{relative_path}"
        source_blob = self.bucket.blob(source_object)
        destination_blob = self.bucket.blob(destination_object)

        token = None
        while True:
            token, _, _ = destination_blob.rewrite(source_blob, token=token)
            if token is None:
                break
        source_blob.delete()
        logging.info("Archived gs://%s/%s -> gs://%s/%s",
                     self.bucket_name, source_object, self.bucket_name, destination_object)
        return f"gs://{self.bucket_name}/{destination_object}"

    # ------------------------------------------------------------------ #
    # one file
    # ------------------------------------------------------------------ #
    def process_file(self, blob, summary: dict) -> None:
        object_name = blob.name
        relative_path = object_name[len(self.source_prefix):]
        staging_fqn = f"{self.dataset_fqn}.{self.safe_table_name(relative_path)}"
        gcs_uri = f"gs://{self.bucket_name}/{object_name}"
        change_type = self.change_types.get(object_name, "NEW")

        # Capture object details now: the object is deleted after archiving.
        gcs_details = {
            "size_bytes": blob.size,
            "md5_hash": blob.md5_hash,
            "gcs_generation": str(blob.generation) if blob.generation else None,
            "content_type": blob.content_type,
            "gcs_created_at": blob.time_created.isoformat() if blob.time_created else None,
            "gcs_updated_at": blob.updated.isoformat() if blob.updated else None,
        }

        started_at = utc_now()
        status, error_message = "SUCCESS", None
        rows_loaded = rows_merged = archive_path = None
        quality, business = {}, {}

        logging.info("Starting processing for %s (%s)", gcs_uri, change_type)
        try:
            self.validate_header(object_name)
            rows_loaded = self.load_file_to_staging(gcs_uri, staging_fqn)

            try:  # duplicate analysis must never block the load
                quality = self.get_quality_stats(staging_fqn, object_name)
            except Exception:  # noqa: BLE001
                logging.exception("Duplicate analysis failed for %s", object_name)

            rows_merged = self.merge_into_target(staging_fqn, object_name)

            try:
                business = self.get_business_stats(object_name)
            except Exception:  # noqa: BLE001
                logging.exception("Business stats failed for %s", object_name)

            archive_path = self.archive_object(object_name, relative_path)
            logging.info("Successfully processed and archived %s", gcs_uri)
        except Exception as exc:  # noqa: BLE001
            status = "FAILED"
            error_message = f"{type(exc).__name__}: {exc}"[:4000]
            logging.exception("Failed processing %s", gcs_uri)

        ended_at = utc_now()
        duration = round((ended_at - started_at).total_seconds(), 3)

        self.append_rows(self.audit_fqn, [{
            "audit_id": str(uuid.uuid4()),
            "run_id": self.run_id,
            "dag_id": self.cfg.get("pipeline_name"),
            "task_id": self.cfg.get("task_id"),
            "logical_date": self.cfg.get("logical_date"),
            "try_number": self.cfg.get("try_number"),
            "source_file": object_name,
            "change_type": change_type,
            "status": status,
            "rows_loaded": rows_loaded,
            "rows_inserted": quality.get("rows_inserted"),
            "rows_updated": quality.get("rows_updated"),
            "rows_merged": rows_merged,
            "duplicate_rows": quality.get("duplicate_rows"),
            "blank_id_rows": quality.get("blank_id_rows"),
            "cross_file_duplicate_ids": quality.get("cross_file_duplicate_ids"),
            "error_message": error_message,
            "started_at": started_at.isoformat(),
            "ended_at": ended_at.isoformat(),
            "duration_seconds": duration,
        }])

        self.append_rows(self.metadata_fqn, [{
            "run_id": self.run_id,
            "source_file": object_name,
            "file_name": Path(object_name).name,
            "bucket": self.bucket_name,
            "bq_source_table": staging_fqn,
            "target_table": self.target_fqn,
            "rows_loaded": rows_loaded,
            "rows_merged": rows_merged,
            "load_status": status,
            "archive_path": archive_path,
            "processed_at": ended_at.isoformat(),
            **gcs_details,
        }])

        summary["files"].append({
            "source_file": object_name,
            "change_type": change_type,
            "status": status,
            "size_bytes": gcs_details["size_bytes"],
            "source_table": staging_fqn if rows_loaded is not None else None,
            "archive_path": archive_path,
            "rows_loaded": rows_loaded,
            "rows_merged": rows_merged,
            "rows_inserted": quality.get("rows_inserted"),
            "rows_updated": quality.get("rows_updated"),
            "distinct_ids": quality.get("distinct_ids"),
            "duplicate_rows": quality.get("duplicate_rows"),
            "blank_id_rows": quality.get("blank_id_rows"),
            "cross_file_duplicate_ids": quality.get("cross_file_duplicate_ids"),
            "net_amount": business.get("net_amount"),
            "gross_amount": business.get("gross_amount"),
            "discount_amount": business.get("discount_amount"),
            "min_date": business.get("min_date"),
            "max_date": business.get("max_date"),
            "stores": business.get("stores"),
            "duration_seconds": duration,
            "error": error_message,
        })
        if status == "SUCCESS":
            summary["files_succeeded"] += 1
            summary["rows_loaded"] += rows_loaded or 0
            summary["rows_merged"] += rows_merged or 0
            for key in ("rows_inserted", "rows_updated", "duplicate_rows",
                        "blank_id_rows", "cross_file_duplicate_ids"):
                summary[key] += quality.get(key) or 0
            summary["net_amount"] += business.get("net_amount") or 0.0
        else:
            summary["files_failed"] += 1

    # ------------------------------------------------------------------ #
    # tables (so the job also works when started by hand, without the DAG)
    # ------------------------------------------------------------------ #
    def ensure_tables(self) -> None:
        # An existing dataset has a fixed location; use it instead of the configured one so a
        # wrong "location" setting cannot cause "Dataset ... was not found in location ...".
        try:
            actual = self.bq.get_dataset(self.dataset_fqn).location
            if actual and actual != self.location:
                logging.warning("Dataset %s is in %s, not %s; using %s",
                                self.dataset_fqn, actual, self.location, actual)
                self.location = actual
        except Exception:  # noqa: BLE001 - dataset does not exist yet: it is created below
            pass

        dataset = bigquery.Dataset(self.dataset_fqn)
        dataset.location = self.location
        self.bq.create_dataset(dataset, exists_ok=True)

        statements = [
            f"""
            CREATE TABLE IF NOT EXISTS `{self.target_fqn}` (
              `Transaction_ID` STRING, `Date` DATE, `Time` TIME, `Store_ID` STRING,
              `Store_Location` STRING, `Product_ID` STRING, `Product_Name` STRING,
              `Category` STRING, `Quantity` INT64, `Unit_Price` NUMERIC,
              `Discount_Percent` NUMERIC, `Total_Amount` NUMERIC, `Payment_Method` STRING,
              `Customer_Type` STRING, `Cashier_ID` STRING, transaction_datetime DATETIME,
              gross_amount NUMERIC, discount_amount NUMERIC, net_amount NUMERIC,
              source_file STRING, processed_at TIMESTAMP
            )
            """,
            f"""
            CREATE TABLE IF NOT EXISTS `{self.audit_fqn}` (
              audit_id STRING, run_id STRING, dag_id STRING, task_id STRING,
              logical_date TIMESTAMP, try_number INT64, source_file STRING, change_type STRING,
              status STRING, rows_loaded INT64, rows_inserted INT64, rows_updated INT64,
              rows_merged INT64, duplicate_rows INT64, blank_id_rows INT64,
              cross_file_duplicate_ids INT64, error_message STRING, started_at TIMESTAMP,
              ended_at TIMESTAMP, duration_seconds FLOAT64
            )
            PARTITION BY DATE(started_at)
            """,
            f"""
            CREATE TABLE IF NOT EXISTS `{self.metadata_fqn}` (
              run_id STRING, source_file STRING, file_name STRING, bucket STRING,
              size_bytes INT64, md5_hash STRING, gcs_generation STRING, content_type STRING,
              gcs_created_at TIMESTAMP, gcs_updated_at TIMESTAMP, bq_source_table STRING,
              target_table STRING, rows_loaded INT64, rows_merged INT64, load_status STRING,
              archive_path STRING, processed_at TIMESTAMP
            )
            PARTITION BY DATE(processed_at)
            """,
        ]
        for statement in statements:
            self.bq.query(statement, location=self.location).result()

    # ------------------------------------------------------------------ #
    # whole run
    # ------------------------------------------------------------------ #
    def write_summary(self, summary: dict) -> None:
        uri = self.cfg["summary_uri"]
        bucket_name, object_name = uri[len("gs://"):].split("/", 1)
        self.gcs.bucket(bucket_name).blob(object_name).upload_from_string(
            json.dumps(summary, default=str), content_type="application/json"
        )
        logging.info("Run summary written to %s", uri)

    def run(self) -> dict:
        summary = {
            "run_id": self.run_id,
            "status": "SUCCESS",
            "started_at": utc_now().isoformat(),
            "ended_at": None,
            "files_found": 0,
            "files_succeeded": 0,
            "files_failed": 0,
            "rows_loaded": 0,
            "rows_inserted": 0,
            "rows_updated": 0,
            "rows_merged": 0,
            "duplicate_rows": 0,
            "blank_id_rows": 0,
            "cross_file_duplicate_ids": 0,
            "net_amount": 0.0,
            "files": [],
            "fatal_error": None,
        }
        try:
            self.ensure_tables()
            csv_blobs = self.list_source_blobs()
            summary["files_found"] = len(csv_blobs)
            if not csv_blobs:
                logging.info("No CSV files found under gs://%s/%s", self.bucket_name, self.source_prefix)
            for blob in csv_blobs:
                self.process_file(blob, summary)
            if summary["files_failed"]:
                summary["status"] = "FAILED"
        except Exception as exc:  # noqa: BLE001
            summary["status"] = "FAILED"
            summary["fatal_error"] = f"{type(exc).__name__}: {exc}"[:4000]
            logging.exception("Job failed")
        finally:
            summary["ended_at"] = utc_now().isoformat()
            try:
                self.write_summary(summary)
            except Exception:  # noqa: BLE001
                logging.exception("Could not write the run summary")
        return summary


def load_config(args) -> dict:
    if args.config_b64:
        cfg = json.loads(base64.b64decode(args.config_b64).decode("utf-8"))
    else:
        cfg = json.loads(json.dumps(DEFAULT_CONFIG))  # deep copy
        logging.info("No --config-b64 argument; using the DEFAULT_CONFIG embedded in this script")

    # Optional overrides for hand-started runs (e.g. --project-id=... --dataset-id=... --bq-location=...).
    if getattr(args, "project_id", None):
        cfg["project_id"] = args.project_id
    if getattr(args, "dataset_id", None):
        cfg["dataset_id"] = args.dataset_id
    if getattr(args, "bq_location", None):
        cfg["location"] = args.bq_location

    # Defaults for runs that were started by hand (no DAG-provided run details).
    cfg.setdefault("run_id", f"manual-{utc_now():%Y%m%dT%H%M%S}")
    cfg.setdefault("pipeline_name", "manual")
    cfg.setdefault("task_id", "manual_run")
    cfg.setdefault("change_types", {})
    cfg.setdefault("try_number", None)
    cfg.setdefault("logical_date", None)
    if not cfg.get("summary_uri"):
        prefix = cfg.get("summary_prefix", "dataproc/summaries/")
        cfg["summary_uri"] = f"gs://{cfg['bucket']}/{prefix}{cfg['run_id']}.json"
    return cfg


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    # Makes it obvious in the batch logs what the driver actually received.
    print("Driver arguments received:",
          [a if a.startswith("--") else f"<{len(a)} chars>" for a in sys.argv[1:]], flush=True)

    parser = argparse.ArgumentParser()
    parser.add_argument("--config-b64", default=None)
    parser.add_argument("--project-id", default=None)    # optional overrides, hand-started runs only
    parser.add_argument("--dataset-id", default=None)
    parser.add_argument("--bq-location", default=None)
    args, _unknown = parser.parse_known_args()
    cfg = load_config(args)

    spark = SparkSession.builder.appName(f"sales-csv-{cfg['run_id'][:40]}").getOrCreate()
    spark.conf.set("spark.sql.ansi.enabled", "false")  # bad values become NULL and are counted

    summary = SalesJob(cfg, spark).run()
    spark.stop()

    if summary["status"] != "SUCCESS":
        sys.exit(1)  # makes the Dataproc batch FAILED so the orchestrator can retry


if __name__ == "__main__":
    main()