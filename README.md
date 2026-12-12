# Event-Driven Sales Data Batch Pipeline on Google Cloud

An event-driven batch data engineering pipeline that ingests sales CSV
files from **Google Cloud Storage (GCS)**, coordinates processing
through **Cloud Run Functions and Cloud Composer (Apache Airflow)**,
transforms the data using **PySpark on Dataproc Serverless**, and loads
curated records into **BigQuery**.

The pipeline groups files uploaded close together into one processing
run, validates the incoming CSV structure, performs data-quality checks
and deduplication, merges records into a consolidated BigQuery table,
archives successfully processed files, and records file-level audit and
metadata information.

> **Repository safety:** Do not commit real credentials, Gmail app
> passwords, service-account keys, personal email addresses, or
> environment-specific private endpoints. Keep `config.yaml` out of
> source control if it contains environment-specific values. Commit a
> sanitized `config.yaml.example` instead.

------------------------------------------------------------------------

## 1. Architecture

``` mermaid
flowchart TD
    A[CSV files uploaded] --> B[Google Cloud Storage<br/>source-files/]
    B -->|OBJECT_FINALIZE notification| C[Pub/Sub]
    C --> D[Cloud Run Function<br/>main.py]
    D -->|Authenticated Airflow REST API| E[Cloud Composer<br/>Airflow DAG]
    D -->|Create / join burst lock| L[GCS burst lock]
    E --> F[Wait for upload burst to become quiet]
    F --> G[Close burst lock and list source files]
    G --> H[Submit PySpark batch]
    H --> I[Dataproc Serverless]
    I --> J[Read and validate CSVs]
    J --> K[Per-file BigQuery staging tables]
    K --> M[BigQuery MERGE]
    M --> N[Consolidated target table]
    I --> O[Audit and metadata tables]
    I --> P[Archive successful files in GCS]
    I --> Q[JSON run summary in GCS]
    Q --> E
    E --> R[Completion email notification]
```

### Google Cloud services

  -----------------------------------------------------------------------
  Service                             Responsibility
  ----------------------------------- -----------------------------------
  Google Cloud Storage                Stores incoming CSV files, the
                                      burst lock, the PySpark script, run
                                      summaries, and archived files.

  Pub/Sub                             Delivers GCS object notifications
                                      to the Cloud Run function.

  Cloud Run Function                  Validates the GCS event, creates or
                                      joins an upload-burst lock, and
                                      triggers the Composer DAG through
                                      the Airflow REST API.

  Cloud Composer (Apache Airflow)     Orchestrates the workflow, waits
                                      for an upload burst to finish,
                                      submits the Dataproc batch, and
                                      sends notifications.

  Dataproc Serverless                 Runs the PySpark batch without
                                      requiring a long-lived Dataproc
                                      cluster.

  PySpark                             Reads CSV files, validates headers
                                      and data types, loads staging
                                      tables, calculates quality metrics,
                                      and prepares data for merge.

  BigQuery                            Stores per-file staging data, the
                                      consolidated sales table, audit
                                      records, and metadata records.
  -----------------------------------------------------------------------

------------------------------------------------------------------------

## 2. End-to-End Workflow

1.  A CSV file is uploaded to the configured GCS source prefix.
2.  GCS publishes an `OBJECT_FINALIZE` notification through Pub/Sub.
3.  Pub/Sub invokes the Cloud Run function.
4.  The function decodes the event and checks the event type, bucket,
    source prefix, CSV extension, and object generation.
5.  The function atomically creates a GCS burst-lock object for the
    first upload in a burst. Later uploads join the existing burst
    instead of triggering separate DAG runs.
6.  The function triggers the Composer DAG through the authenticated
    Airflow REST API.
7.  The DAG waits until no new upload has appeared for the configured
    quiet period, subject to a maximum wait time.
8.  The DAG closes the burst lock and submits a Dataproc Serverless
    PySpark batch.
9.  The DAG passes the runtime configuration to the PySpark script as a
    Base64-encoded JSON argument (`--config-b64`).
10. PySpark lists CSV files under the source prefix, validates each
    file, reads it with Spark, applies configured data types, and writes
    a per-file BigQuery staging table.
11. The job calculates duplicate and business metrics, then performs a
    BigQuery `MERGE` into the consolidated target table.
12. For a successfully processed file, the job copies it to a
    date-partitioned archive path and deletes the source object after
    the copy completes.
13. The job writes one audit record and one metadata record per file
    attempt, and writes a JSON run summary to GCS.
14. Composer reads the run summary and sends the completion email. The
    completion notification task is configured to run even if the
    processing task fails.

### Upload-burst behaviour

The configured batching values are:

  ------------------------------------------------------------------------------
  Setting                                            Value Purpose
  --------------------- ---------------------------------- ---------------------
  `quiet_seconds`                                     `30` Treat the burst as
                                                           complete after 30
                                                           seconds without a new
                                                           upload.

  `max_wait_seconds`                                 `300` Do not wait longer
                                                           than five minutes for
                                                           the burst to settle.

  `lock_object`           `dataproc/locks/open_burst.json` GCS object used by
                                                           Cloud Run and
                                                           Composer to
                                                           coordinate the burst.
  ------------------------------------------------------------------------------

The lock object path in `config.yaml` must match the lock object path
used by `main.py`.

------------------------------------------------------------------------

## 3. Repository Structure

Use the following structure when organizing the project in GitHub:

``` text
event-driven-sales-data-pipeline/
│
├── README.md
├── .gitignore
├── cloud-run/
│   ├── main.py
│   └── requirements.txt
│
├── composer/
│   ├── dags/
│   │   ├── gcs_sales_csv_to_bigquery_dag.py
│   │   ├── sales_csv_batch_job.py
│   │   └── config.yaml.example
│   └── requirements.txt
│
└── docs/
    └── architecture.png
```

The Composer DAG expects `config.yaml` in the same directory as the DAG.
The DAG also looks for a local `sales_csv_batch_job.py` beside itself
and uploads it to the configured GCS script URI when the file exists.

**Important filename detail:** rename the supplied PySpark source file
to `sales_csv_batch_job.py` before placing it beside the DAG, unless you
change the DAG's `dataproc.local_script` setting to match the filename.
The configured GCS script URI should also point to the deployed script.

The structure above is a suggested GitHub layout. It is not evidence
that all folders or requirements files already exist in the supplied
source project.

------------------------------------------------------------------------

## 4. Configuration

The Composer DAG loads a YAML file named `config.yaml` from its own
directory. Keep the real configuration in the Composer environment, and
use a sanitized example in GitHub.

### Example configuration

Create `composer/dags/config.yaml.example`:

``` yaml
gcp:
  project_id: "YOUR_GCP_PROJECT_ID"
  dataset_id: "YOUR_BIGQUERY_DATASET"
  location: "us-east4"

gcs:
  bucket: "YOUR_GCS_BUCKET"
  source_prefix: "source-files/"
  archive_prefix: "archive/"

schedule:
  cron: "0 5 * * *"
  timezone: "Asia/Kolkata"

bigquery:
  target_table: "processed_sales_data"
  source_table_prefix: ""
  create_target_if_missing: true
  audit_table: "audit_table"
  metadata_table: "metadata_table"

notification:
  enabled: true
  email_to:
    - "YOUR_NOTIFICATION_EMAIL"
  skip_when_no_files: true
  smtp:
    host: "smtp.gmail.com"
    port: 587
    user: "YOUR_SMTP_USERNAME"
    # Do not store app_password in this file.
    # Configure Airflow Variable: smtp_app_password
    from_name: "Sales Data Pipeline"

batching:
  quiet_seconds: 30
  max_wait_seconds: 300
  lock_object: "dataproc/locks/open_burst.json"

dataproc:
  region: "us-east4"
  runtime_version: "1.2"
  script_uri: "gs://YOUR_GCS_BUCKET/dataproc/scripts/sales_csv_batch_job.py"
  temp_bucket: "YOUR_GCS_BUCKET"
  summary_prefix: "dataproc/summaries/"
  timeout_minutes: 120
  schedule_cron: null
  properties:
    spark.dynamicAllocation.maxExecutors: "4"

source_schema:
  - {name: "Transaction_ID", type: "STRING"}
  - {name: "Date", type: "DATE"}
  - {name: "Time", type: "TIME"}
  - {name: "Store_ID", type: "STRING"}
  - {name: "Store_Location", type: "STRING"}
  - {name: "Product_ID", type: "STRING"}
  - {name: "Product_Name", type: "STRING"}
  - {name: "Category", type: "STRING"}
  - {name: "Quantity", type: "INT64"}
  - {name: "Unit_Price", type: "NUMERIC"}
  - {name: "Discount_Percent", type: "NUMERIC"}
  - {name: "Total_Amount", type: "NUMERIC"}
  - {name: "Payment_Method", type: "STRING"}
  - {name: "Customer_Type", type: "STRING"}
  - {name: "Cashier_ID", type: "STRING"}
```

Copy the example to `config.yaml` in the Composer `dags/` directory and
replace the placeholders with the values for your environment.

### Scheduling note --- verify before deployment

The supplied YAML has a top-level `schedule.cron` value of `0 5 * * *`,
but the supplied DAG code sets its Airflow `schedule` from
`dataproc.schedule_cron`:

``` python
schedule=DP.get("schedule_cron")
```

In the supplied configuration, `dataproc.schedule_cron` is `null`.
Therefore, **the DAG code as currently written is event/manual-triggered
only**; the top-level `schedule.cron` value is not currently used to
schedule the DAG. The YAML comment describing a daily schedule is not
consistent with this DAG implementation.

If a daily 5:00 AM Asia/Kolkata safety-net schedule is required, update
the DAG code to build its schedule from the top-level `schedule.cron`
and timezone configuration, or set `dataproc.schedule_cron` to the
intended cron expression and ensure the DAG applies the intended
timezone. Do not assume the top-level value is active until this is
corrected and tested.

------------------------------------------------------------------------

## 5. Source CSV Schema

The pipeline expects the CSV header names and order to match the
configured schema.

    \# Column               Type
  ---- -------------------- ---------
     1 `Transaction_ID`     STRING
     2 `Date`               DATE
     3 `Time`               TIME
     4 `Store_ID`           STRING
     5 `Store_Location`     STRING
     6 `Product_ID`         STRING
     7 `Product_Name`       STRING
     8 `Category`           STRING
     9 `Quantity`           INT64
    10 `Unit_Price`         NUMERIC
    11 `Discount_Percent`   NUMERIC
    12 `Total_Amount`       NUMERIC
    13 `Payment_Method`     STRING
    14 `Customer_Type`      STRING
    15 `Cashier_ID`         STRING

The PySpark job checks the CSV header against the configured column
names and order. It reads raw fields as strings, trims values, casts
them according to the configured types, and fails the file when a
non-empty value cannot be converted to its configured type.

------------------------------------------------------------------------

## 6. Data Processing and BigQuery Logic

### Per-file staging

Each CSV file is loaded into its own BigQuery staging table. The staging
table name is derived from the file path using the script's table-name
sanitization logic and the configured source table prefix.

### Data quality checks

The job calculates metrics including:

-   Total rows read.
-   Blank transaction IDs.
-   Distinct transaction IDs.
-   Duplicate transaction rows within a file.
-   Existing transaction IDs for the same source file.
-   Transaction IDs also present in other source files.

### Consolidated table merge

The PySpark job executes a BigQuery `MERGE` into the configured target
table, `processed_sales_data`.

The match key is:

``` sql
T.source_file = S.source_file
AND T.Transaction_ID = S.Transaction_ID
```

Within a source file, duplicate transaction IDs are collapsed using the
latest `Date` and `Time` ordering before the merge. Matching records are
updated; new records are inserted.

**Deduplication scope:** the merge key includes `source_file`.
Therefore, the same `Transaction_ID` appearing in two different source
files is reported as a cross-file duplicate metric, but is not globally
deduplicated by this merge key.

### Derived sales metrics

The merge logic derives:

-   `transaction_datetime`
-   `gross_amount`
-   `discount_amount`
-   `net_amount`
-   `processed_at`
-   `source_file`

The business summary also calculates totals and date/store metrics for
the processed source file.

------------------------------------------------------------------------

## 7. BigQuery Tables

The pipeline uses the following BigQuery tables:

  -----------------------------------------------------------------------
  Table                               Purpose
  ----------------------------------- -----------------------------------
  `processed_sales_data`              Consolidated sales data populated
                                      through the `MERGE` operation.

  Per-file staging tables             Temporary/intermediate tables
                                      populated from individual CSV
                                      files.

  `audit_table`                       One processing-attempt record per
                                      file, including status, row counts,
                                      timings, duplicate metrics, and
                                      errors.

  `metadata_table`                    File metadata such as GCS
                                      bucket/object details, source
                                      staging table, target table, row
                                      counts, processing status, and
                                      archive path.
  -----------------------------------------------------------------------

The DAG and PySpark script contain logic to create the target, audit,
and metadata tables if they do not already exist, subject to the
configured options and the service account's permissions.

------------------------------------------------------------------------

## 8. Archive and Failure Handling

-   Successfully processed files are copied to a date-based archive path
    under the configured archive prefix.
-   The archive path follows this pattern:

``` text
gs://YOUR_GCS_BUCKET/archive/YYYY/MM/DD/<relative-source-file-path>
```

-   The source object is deleted only after the archive copy operation
    completes.
-   Files that fail validation or processing are not archived by the
    successful-file archive step and remain in the source location for
    investigation/retry.
-   File-level processing errors are recorded in the audit table and run
    summary.
-   The PySpark process exits with a non-zero status if the overall run
    summary indicates failure, allowing the Dataproc batch to report
    failure to the orchestrating DAG.

------------------------------------------------------------------------

## 9. Run Summary and Email Notifications

The PySpark job writes a JSON run summary under the configured summary
prefix, for example:

``` text
gs://YOUR_GCS_BUCKET/dataproc/summaries/<run-summary>.json
```

The Composer DAG reads this summary and prepares a completion email
containing pipeline status and processing metrics such as:

-   Files found, succeeded, and failed.
-   Rows loaded, inserted, and updated.
-   Duplicate and blank transaction ID counts.
-   Sales totals and date range.
-   Per-file processing status and archive path.
-   Dataproc batch information and errors, when available.

The completion email task uses Airflow's `ALL_DONE` trigger rule so it
can run after the Dataproc task completes, including failure cases. When
configured to skip notifications for an empty successful run, no
completion email is sent if no files were found.

### SMTP credential handling

The DAG's password lookup precedence is:

1.  Environment variable `SMTP_APP_PASSWORD`.
2.  Airflow Variable `smtp_app_password`.
3.  YAML `notification.smtp.app_password` fallback.

For a deployed environment, use the environment variable or Airflow
Variable/Secret Manager integration. Do not commit the password in YAML
or Python source code. If a password has been exposed, revoke it and
create a replacement.

------------------------------------------------------------------------

## 10. Deployment Overview

Deployment details vary by GCP environment. The following is the
high-level deployment sequence for this codebase.

### A. Prepare GCP resources

1.  Select or create the GCP project.
2.  Enable the required Google Cloud APIs for Cloud Storage, Pub/Sub,
    Cloud Run Functions, Cloud Composer, Dataproc, and BigQuery.
3.  Create the GCS bucket and the BigQuery dataset in the intended
    locations.
4.  Configure GCS notifications for object-finalize events and route
    them through Pub/Sub to the Cloud Run function.
5.  Create or configure the Composer environment and Dataproc Serverless
    access.
6.  Configure service accounts and grant least-privilege IAM
    permissions.

### B. Deploy the Cloud Run function

1.  Deploy `cloud-run/main.py` as a function using the appropriate
    Python runtime.
2.  Install the dependencies listed in `cloud-run/requirements.txt`.
3.  Configure the function's runtime identity with permission to
    read/write the burst-lock object and invoke the Composer Airflow
    REST API.
4.  Set the `AIRFLOW_WEBSERVER_URL` environment variable to the Composer
    Airflow web-server base URL.
5.  Set or verify `DAG_ID`, `LOCK_OBJECT`, `PROJECT_ID`, bucket, and
    source-prefix values for the target environment.
6.  Configure Pub/Sub/GCS event delivery to invoke the function.

The supplied `main.py` currently contains environment-specific project,
bucket, DAG ID, and Composer URL values. Move these into environment
variables before reusing the code in another project. Do not publish
private environment endpoints unnecessarily.

### C. Deploy the Composer DAG and PySpark script

1.  Copy the DAG into the Composer environment's `dags/` folder.
2.  Copy the actual configuration file as `config.yaml` beside the DAG.
3.  Place the PySpark script beside the DAG with the expected local name
    `sales_csv_batch_job.py`, or configure `dataproc.local_script` to
    match the chosen filename.
4.  Ensure the `dataproc.script_uri` points to the intended GCS
    destination.
5.  The DAG uploads the local PySpark script to the configured GCS
    script URI when the local script exists.
6.  Verify the Composer environment has the Python packages/imports
    required by the DAG, including YAML parsing and the Google Cloud
    client libraries used by the code.
7.  Confirm the DAG appears in Airflow and is unpaused before testing.

### D. Configure SMTP

1.  Configure the SMTP username.
2.  Store the app password in Airflow Variable `smtp_app_password` or a
    suitable secret-management mechanism.
3.  Confirm the Composer worker can reach the SMTP endpoint.
4.  Test notification delivery without exposing credentials in logs or
    Git.

### E. Test the pipeline

1.  Upload one valid CSV file to `source-files/`.
2.  Confirm the GCS event reaches Pub/Sub and invokes the Cloud Run
    function.
3.  Confirm that the function creates the burst lock and triggers the
    expected DAG ID.
4.  Confirm that the DAG waits for the configured quiet period and
    closes the lock.
5.  Confirm that a Dataproc Serverless batch is submitted in the
    configured region.
6.  Inspect Dataproc driver logs for header validation, type conversion,
    staging loads, and merge activity.
7.  Verify rows in the target, audit, and metadata tables.
8.  Verify that the successfully processed file appears in the dated
    archive prefix and is no longer in the source prefix.
9.  Verify the JSON run summary and completion email.
10. Repeat with an invalid header or invalid typed value to test failure
    handling.

------------------------------------------------------------------------

## 11. IAM and Access Considerations

Use dedicated service accounts where practical and grant only the
permissions required by each component.

At a minimum, review access for:

-   **Cloud Run function identity:** read and update the GCS burst-lock
    object; authenticate to and trigger the Composer Airflow REST API.
-   **Composer environment identity:** list/read source objects;
    create/update/delete the burst lock; upload the PySpark script;
    submit and inspect Dataproc batches; read the run summary; access
    BigQuery; and send SMTP notifications.
-   **Dataproc batch identity:** read source CSVs and the PySpark
    script; write archive objects and run summaries; use the temporary
    GCS bucket; create/load/query BigQuery staging and target tables;
    and append audit and metadata records.

Exact IAM roles depend on whether the services use separate or shared
service accounts, the network configuration, and the enabled APIs.
Validate permissions in the target project rather than granting broad
project-wide roles by default.

------------------------------------------------------------------------

## 12. Operational Checks and Troubleshooting

  -----------------------------------------------------------------------
  Symptom                             Checks
  ----------------------------------- -----------------------------------
  Cloud Run function does not trigger Check GCS notification
                                      configuration, Pub/Sub
                                      subscription, function trigger,
                                      event type, bucket, prefix, and
                                      `.csv` extension.

  Function receives event but does    Check `AIRFLOW_WEBSERVER_URL`, DAG
  not start DAG                       ID, Composer Airflow REST API
                                      availability, identity permissions,
                                      and function logs.

  Files are not grouped into one run  Check that Cloud Run and Composer
                                      use the same lock object path and
                                      bucket, and review lock age/state
                                      and batching settings.

  DAG cannot load                     Confirm `config.yaml` is present
                                      beside the DAG, YAML syntax is
                                      valid, and DAG imports/dependencies
                                      are available.

  DAG does not run at the expected    Check the scheduling mismatch
  daily time                          described above: the current DAG
                                      uses `dataproc.schedule_cron`, not
                                      top-level `schedule.cron`.

  Dataproc batch cannot find script   Confirm `dataproc.script_uri`,
                                      local script filename/path, and
                                      Composer's permission to upload the
                                      script.

  CSV fails validation                Compare the CSV header names and
                                      order with the 15-column
                                      `source_schema`; check date, time,
                                      integer, and numeric values.

  BigQuery load or merge fails        Check dataset location, table
                                      schema, Dataproc identity
                                      permissions, BigQuery job
                                      permissions, and Dataproc driver
                                      logs.

  File is not archived                Check the Dataproc job result, GCS
                                      archive permissions, and the
                                      file-level error in `audit_table`.

  Completion email fails              Check SMTP host/port, network
                                      egress, username,
                                      `SMTP_APP_PASSWORD`/Airflow
                                      Variable, and Composer logs.
  -----------------------------------------------------------------------

------------------------------------------------------------------------

## 13. Key Design Concepts Demonstrated

This project demonstrates practical Data Engineering concepts:

-   Event-driven ingestion using GCS notifications, Pub/Sub, and Cloud
    Run.
-   REST API integration between Cloud Run and Airflow.
-   Airflow orchestration and task dependencies.
-   Upload-burst grouping using an atomic GCS lock and generation
    preconditions.
-   Serverless Spark batch processing with Dataproc.
-   Schema/header validation and data type casting with PySpark.
-   BigQuery staging and `MERGE`-based upsert processing.
-   Duplicate analysis and business-level aggregation.
-   File archival and processing audit trails.
-   Run summaries, logging, retry-aware orchestration, and email
    notifications.

------------------------------------------------------------------------

## 14. Project Summary for Interviews

> I developed an event-driven batch data pipeline on Google Cloud to
> process sales CSV files uploaded to Cloud Storage. GCS object-finalize
> events are delivered through Pub/Sub to a Cloud Run function, which
> validates the event and triggers an Airflow DAG in Cloud Composer
> through the REST API. The function uses a GCS lock mechanism to group
> files uploaded within the same time window into one DAG run. Composer
> waits for the upload burst to finish and submits a PySpark batch to
> Dataproc Serverless. The PySpark job validates the CSV schema, applies
> data types, loads per-file staging tables in BigQuery, performs
> duplicate checks, and uses a BigQuery MERGE to upsert records into a
> consolidated sales table. Successfully processed files are archived in
> GCS, while audit and metadata records and a JSON run summary are
> generated. Composer uses the summary to send a completion
> notification.

------------------------------------------------------------------------

## 15. Future Enhancements

Potential improvements to consider:

-   Move project IDs, bucket names, Composer URLs, and other
    environment-specific values out of source code and into
    configuration/environment variables.
-   Store all credentials in Secret Manager or an approved secrets
    integration.
-   Resolve the DAG schedule configuration mismatch and add a deployment
    test for the effective schedule.
-   Add automated unit tests for event decoding, lock handling, CSV
    validation, and transformation logic.
-   Add CI checks for Python formatting, linting, and DAG import
    validation.
-   Add structured alerting and dashboards for failed files, processing
    latency, and batch cost.
-   Define retention and cleanup policies for staging tables, archived
    files, lock objects, and run summaries.
-   Consider whether transaction IDs should be unique globally or only
    within each source file; adjust the merge key if business rules
    require global deduplication.

------------------------------------------------------------------------

## 16. Security Checklist Before Publishing to GitHub

-   [ ] Remove all passwords, tokens, keys, and private credentials.
-   [ ] Revoke any credential that has previously been exposed and
    generate a replacement.
-   [ ] Replace project-specific IDs, bucket names, email addresses, and
    private endpoints with placeholders if the repository is public.
-   [ ] Add `config.yaml` and local secret files to `.gitignore`.
-   [ ] Commit only a sanitized `config.yaml.example`.
-   [ ] Do not commit service-account JSON key files.
-   [ ] Review commit history for previously committed secrets; deleting
    a secret from the latest version does not remove it from Git
    history.
-   [ ] Confirm the README describes the actual deployed behaviour,
    especially the DAG scheduling configuration.

### Suggested `.gitignore`

``` gitignore
# Environment-specific configuration and secrets
config.yaml
.env
.env.*
*.json
!config.yaml.example

# Python
__pycache__/
*.py[cod]
.venv/
venv/

# IDE / OS
.vscode/
.idea/
.DS_Store
Thumbs.db
```

Review the ignore rules before using them: if the repository needs
non-secret JSON fixtures, use a narrower rule instead of ignoring every
JSON file.

