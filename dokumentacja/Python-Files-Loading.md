# Python Data Preparation and Azure File Loading

## 1. Overview

The Python component of the TIMBER project is responsible for preparing source CSV files and uploading them to Azure Blob Storage.

Instead of manually splitting and uploading files, the process is automated through a Python script:

```text
Azure Storage (source)
          |
          v
   Download CSV files
          |
          v
   Validate source data
          |
          v
   Split files by date
          |
          v
   Save prepared CSV files locally
          |
          v
   Upload to Azure (landing)
          |
          v
       Snowpipe
          |
          v
  Confirm Snowpipe load
          |
          v
  Archive loaded files
          |
          v
  Snowflake Silver/Gold refresh
```

The main script is:

`source-to-landing-generator.py`

It shares Snowflake/Azure connectors, configuration loading, source download,
and file validation with `bootstrap-bronze-schema.py` through the
`timber_pipeline/` package.

It supports two execution modes:

- **INITIAL:** Processes the complete historical source data.
- **DAILY:** Uses each active source's `LOAD_TYPE`; `INCREMENTAL` and
  `APPEND` process the configured rolling window, while `FULL` processes the
  complete source file.

### Per-source controls

`WOODWORKS_DB.CONTROL.PIPELINE_CONFIG` controls which files are prepared and
how their date window is chosen:

| Setting | Behavior |
|---|---|
| `IS_ACTIVE` | `FALSE` excludes the source from Python download, validation, preparation, and upload, and skips its Silver merge. Files already in `landing` can still be consumed by Snowpipe and appended to Bronze; suspend that source's pipe separately if queued-file ingestion must stop too. |
| `LOAD_TYPE = 'INCREMENTAL'` | Filters using `INCREMENTAL_COLUMN` and the configured rolling window. `INCREMENTAL_FORMAT` parses that change column; `DATE_COLUMN` still determines the daily file partition. |
| `LOAD_TYPE = 'APPEND'` | Preserves the existing rolling-window behavior using `DATE_COLUMN`; Snowpipe appends the resulting files to Bronze. |
| `LOAD_TYPE = 'FULL'` | In a `DAILY` run, exports all rows in that source file. In `INITIAL`, all sources are full regardless of setting. |
| `FULL_LOAD_MAX_DROP_PERCENT` | Maximum allowed row-count decrease from the last successful full load. Empty full loads and larger decreases fail before upload. |
| `PRIMARY_KEY_COLUMNS` | Business-key metadata used by the Silver merge. Confirm the key against the source grain by running `validation/source-grain-evaluation.sql` before the first Silver refresh. |

Bronze remains append-only: selecting `FULL` replays the complete source into
Bronze and does not truncate it. Silver resolves repeated versions by business
key, preferring the latest source modification/ETL timestamp and then the
pipeline extraction timestamp. Full-load row-count baselines are updated only
after all uploaded files are confirmed loaded by Snowpipe. Re-running
`00_setup.sql` preserves operator changes to `IS_ACTIVE`, `LOAD_TYPE`, keys,
and incremental columns.

The loader adds `PIPELINE_EXTRACTED_AT` and `PIPELINE_RUN_ID` to prepared CSVs
for lineage and deterministic ordering of repeated extracts; both use UTC.
`02_bronze-tables.sql` adds the corresponding Bronze columns; run it before
loading prepared files. On existing Bronze tables, it adds the columns if
they are missing.

For an existing deployment, `00_setup.sql` fills missing key/incremental
metadata but intentionally preserves current `LOAD_TYPE` and `IS_ACTIVE`
values. Set the desired mode explicitly, for example:

```sql
UPDATE WOODWORKS_DB.CONTROL.PIPELINE_CONFIG
SET IS_ACTIVE = FALSE
WHERE SOURCE_TABLE = 'SAP_INV_REV';

UPDATE WOODWORKS_DB.CONTROL.PIPELINE_CONFIG
SET LOAD_TYPE = 'FULL'
WHERE SOURCE_TABLE IN ('DELIVERY_NOTES', 'MIXDESIGN_COST_DAILY');
```

Re-enable a source by setting `IS_ACTIVE = TRUE`. `00_setup.sql` will not
silently reset these choices on a later setup run.

An incremental window cannot detect a correction whose configured incremental
date is outside that window. Use a full load for a source without a reliable
source-modified timestamp (or to recover old corrections). The pipeline does
not infer source deletions from records missing in a partial extract; deletion
handling requires an explicit source tombstone or a validated complete
snapshot.

The seeded delivery-notes and daily production-cost sources use `FULL` because
they have no configured source-modified timestamp; the other seeded feeds use
their date or source-modified column for the rolling incremental window.
Reconcile this choice and the configured key candidates with current source
data before resuming the Snowflake refresh task.

---

### Fresh Warehouse Bootstrap

Execute the numbered setup SQL files in ascending order. Each script states
its prerequisite at the top:

1. `00_setup.sql` creates the database, schemas, warehouse, configuration, and
   core `PIPELINE_RUN_LOG`.
2. `01_azure-storage-integration.sql` creates the external stage and
   integrations. Confirm it can read the Azure `landing` container.
3. Before `02_bronze-tables.sql`, configure Python dependencies and credentials
   and run:

   ```bash
   python bootstrap-bronze-schema.py prepare
   ```

   This downloads each configured source CSV and stages a header-only sample
   under `landing/__schema_bootstrap__/<TARGET_TABLE>/schema.csv`. It includes
   inactive sources and does not put source records in Snowpipe folders.
4. `02_bronze-tables.sql` infers the Bronze schemas from those samples.
   Optionally remove the samples with
   `python bootstrap-bronze-schema.py cleanup`; rerun `prepare` before
   re-executing 02 if you removed them.
5. `03_pipeline_run_log.sql` creates `PIPELINE_FILE_AUDIT` and
   `SP_SYNC_SNOWPIPE_FILE_AUDIT()` and upgrades legacy run-log columns.
6. `04_data-ingress-update.sql` creates the Snowpipes.
7. `05_silver-tables.sql` creates the Silver refresh procedures.
8. `06_gold-layer.sql` creates Gold objects and the warehouse refresh
   procedure/task.
9. After all numbered setup SQL files have run, start the initial feed:

   ```bash
   TIMBER_RUN_MODE=INITIAL python source-to-landing-generator.py
   ```

   The loader preflights its run-log, audit-procedure, and active-source pipe
   prerequisites before it downloads or uploads files. Its Snowflake role must
   be able to view/monitor the active pipes.
10. Run `validation/source-grain-evaluation.sql` and confirm the source keys
    before the first warehouse refresh. Then run
    `CALL WOODWORKS_DB.CONTROL.SP_REFRESH_WAREHOUSE();`.
11. Review `validation/silver-validation.sql` and
    `validation/gold-validation.sql` before resuming the scheduled task.

`manual_initial_load.sql` is an optional alternative to Snowpipe. It requires
transformed CSVs already uploaded to the standard landing folders. Do not run
it for files that the Python feed/Snowpipe path will ingest.

`05_silver-tables.sql` only creates procedures; it does not refresh Silver
while the setup scripts are being installed. The warehouse refresh runs only
after the feed and source-grain check.

## 2. Python Environment Setup

A dedicated virtual environment should be created for the project. This keeps project dependencies isolated from the system Python installation.

The project uses Python 3.14.

### Create a Virtual Environment

From the project root directory:

```bash
/opt/homebrew/opt/python@3.14/bin/python3.14 -m venv .venv
```

### Activate the Environment

```bash
source .venv/bin/activate
```

Verify that the correct Python installation is being used:

```bash
python --version
which python
```

Expected Python executable:

```text
/Users/<username>/Desktop/TIMBER/.venv/bin/python
```

Whenever working on the project, activate `.venv` before running Python commands.

To leave the environment:

```bash
deactivate
```

---

## 3. Install Python Dependencies

The pipeline requires the following libraries:

| Package | Purpose |
|---|---|
| `pandas` | Reading, validating, filtering and splitting CSV files |
| `azure-identity` | Authentication with Microsoft Azure |
| `azure-storage-blob` | Downloading and uploading files in Azure Blob Storage |
| `snowflake-connector-python` | Reading pipeline configuration and recording/checking runs |
| `python-dotenv` | Loading local Snowflake connection settings from `.env` |

Install the pinned project dependencies:

```bash
python -m pip install -r requirements.txt
```

Verify installed packages:

```bash
python -m pip list
```

### Requirements File

To keep track of installed dependencies, generate a `requirements.txt` file:

```bash
python -m pip freeze > requirements.txt
```

This records the installed package versions.

When setting up the project on another machine, create and activate a virtual environment first, then install the recorded dependencies:

```bash
python -m pip install -r requirements.txt
```

Update `requirements.txt` whenever project dependencies change.

---

## 4. Azure Authentication and Access Control

The Python script uses `DefaultAzureCredential` to authenticate with Azure.

This allows the script to use the credentials from Azure CLI without storing account keys or passwords in the source code.

### Install Azure CLI

Install Azure CLI if it is not already available:

https://learn.microsoft.com/en-us/cli/azure/install-azure-cli

### Log in to Azure

```bash
az login
```

If multiple subscriptions are available, select the correct one:

```bash
az account set --subscription "<SUBSCRIPTION_ID>"
```

Verify the active subscription:

```bash
az account show --output table
```

### Configure Storage Permissions

The Azure account used by the script requires the following role:

**Storage Blob Data Contributor**

Navigate to:

**Azure Portal → Storage Account → Access Control (IAM) → Add role assignment**

1. Select `Storage Blob Data Contributor`.
2. Choose `User, group, or service principal`.
3. Select the account used with `az login`.
4. Assign the role at the Storage Account level.

This role provides the necessary Blob Storage data permissions for the project:

- Read source files.
- Upload prepared files to `landing`.
- Move blobs to `archive` only after a successful Snowpipe load.

Note that listing containers and reading blobs are different permissions. Successful `az storage container list` does not necessarily mean that blob access is configured.

### Verify Blob Access

List the files in `source`:

```bash
az storage blob list \
  --account-name sttimber001 \
  --container-name source \
  --auth-mode login \
  --output table
```

Count the files:

```bash
az storage blob list \
  --account-name sttimber001 \
  --container-name source \
  --auth-mode login \
  --query "length(@)" \
  --output tsv
```

Expected result:

```text
8
```

---

## 5. Project Directory Structure

The script uses local directories to organize downloaded source files and generated output.

```text
TIMBER/
│
├── .venv/
├── bootstrap-bronze-schema.py
├── 00_setup.sql
├── 01_azure-storage-integration.sql
├── 02_bronze-tables.sql
├── 03_pipeline_run_log.sql
├── 04_data-ingress-update.sql
├── 05_silver-tables.sql
├── 06_gold-layer.sql
├── manual_initial_load.sql
├── validation/
│   ├── source-grain-evaluation.sql
│   ├── silver-validation.sql
│   └── gold-validation.sql
├── timber_pipeline/
│   ├── connectors.py
│   ├── configuration.py
│   ├── source_files.py
│   ├── validators.py
│   ├── preflight.py
│   └── schema_bootstrap.py
├── data/
│   ├── source/
│   │   └── Original downloaded CSV files
│   │
│   ├── landing/
│   │   └── INITIAL_<run_id>/
│   │       ├── ANAPLAN_RMCPNL/
│   │       ├── DELIVERY_NOTES/
│   │       ├── MIXDESIGN_COST_DAILY/
│   │       ├── SAP_CASH_CONTRACT/
│   │       ├── SAP_INV_COST/
│   │       ├── SAP_INV_REV/
│   │       ├── SF_ACCOUNT/
│   │       └── SF_SUBSCRIPTION/
│   │
│   └── archive/
│       └── INITIAL_<run_id>/
│
├── source-to-landing-generator.py
├── requirements.txt
└── ...
```

Each execution creates a separate local landing directory identified by its mode and
microsecond-resolution run ID. After Snowpipe confirms a file was loaded, the script
copies it to local `data/archive/` and the Azure `archive` container, then removes that
specific blob from Azure `landing`.

This prevents generated files from different executions from being mixed together.

The `data/source/`, `data/landing/`, and `data/archive/` directories contain working
data and are excluded from Git.

---

## 6. Configure the Generator

### Execution Mode

Set `TIMBER_RUN_MODE` for the process. It defaults to `DAILY`, so the active
per-source `LOAD_TYPE` controls each source without editing the script.

Available values:

| Mode | Description |
|---|---|
| `INITIAL` | Processes all available historical records |
| `DAILY` | Processes only the most recent configured number of days |

For daily processing, the number of days is controlled by:

```python
REPROCESS_DAYS = 7
```

This example means that the script processes the last seven calendar days, including today.

### Azure Configuration

The script uses the following settings:

```python
STORAGE_ACCOUNT = "sttimber001"

SOURCE_CONTAINER = "source"
LANDING_CONTAINER = "landing"
ARCHIVE_CONTAINER = "archive"

DOWNLOAD_FROM_AZURE = True
UPLOAD_TO_AZURE = True
```

These settings enable downloading source files and uploading generated files.

### Source File Configuration

Each source file is mapped to its corresponding date column, date format and destination folder.

For example:

```python
"timber_sap_inv_rev_v2.csv": {
    "split_column": "INVOICE_DATE",
    "date_format": "%Y-%m-%d",
    "landing_folder": "SAP_INV_REV"
}
```

The configuration must match the actual CSV column names and date formats.
The generator reads CSV columns as text and converts only the configured date column,
so identifiers with leading zeroes remain unchanged.

---

## 7. Run the Generator

Activate the virtual environment:

```bash
source .venv/bin/activate
```

Run the script:

```bash
python source-to-landing-generator.py
```

### INITIAL Mode

Use INITIAL when loading the complete historical dataset.

The script:

1. Downloads all configured source CSV files from Azure.
2. Validates that the required files and date columns exist.
3. Parses and validates the date values.
4. Splits each source file into separate daily CSV files.
5. Saves the generated files locally.
6. Uploads the generated files to Azure `landing`.
7. Waits for Snowpipe load results and archives only successfully loaded files.

The generated filenames contain the processing run ID to distinguish separate executions.

Example:

```text
SAP_INV_REV/
├── SAP_INV_REV_2026-11-01_i20261123_153000_123456.csv
├── SAP_INV_REV_2026-11-02_i20261123_153000_123456.csv
└── SAP_INV_REV_2026-11-03_i20261123_153000_123456.csv
```

### DAILY Mode

Use DAILY for subsequent processing runs.

For the first historical run, use:

```bash
TIMBER_RUN_MODE=INITIAL python source-to-landing-generator.py
```

For routine runs, use the default or specify:

```bash
TIMBER_RUN_MODE=DAILY python source-to-landing-generator.py
```

In `DAILY` mode, `REPROCESS_DAYS` controls the rolling window for sources
configured as `INCREMENTAL` or `APPEND`.

For example:

```python
REPROCESS_DAYS = 7
```

The generated files receive a run-specific revision suffix:

```text
SAP_INV_REV_2026-11-23_r20261123_153000_123456.csv
```

This allows the same business date to be processed again with a distinct filename.

**Important:** DAILY mode reprocesses a rolling date window. It is not an incremental
change-data-capture mechanism. Bronze intentionally retains loaded history; Silver
removes exact repeats and applies business-key rules where a reliable update timestamp
exists.

---

## 8. Azure Upload and Snowpipe Ingestion

Generated files are uploaded to the `landing` container.

The Azure blob path follows this structure:

```text
<landing_folder>/<filename>
```

For example:

```text
landing/SAP_INV_REV/SAP_INV_REV_2026-11-23_r20261123_153000.csv
```

The local run directory is not included in the Azure blob path.

This is important because Snowpipe listens for files in specific directories configured in Snowflake.

After uploading, the script polls the Snowflake file-load audit synchronized from
`COPY_HISTORY`. A file is moved to `archive` only after Snowpipe reports success.
Failed or timed-out files remain in `landing` for investigation and retry.

Once a file is uploaded:

1. Azure Blob Storage generates a `Blob Created` event.
2. Event Grid sends the event to the configured Storage Queue.
3. Snowflake receives the notification.
4. The appropriate Snowpipe loads the file into its Bronze table.
5. The Python script records the run outcome and archives successful files.

No manual `COPY INTO` command is required for normal automatic ingestion.

---

## 9. Verify the Ingestion

After the script finishes, inspect the run and file audit tables:

```sql
SELECT *
FROM WOODWORKS_DB.CONTROL.V_PIPELINE_RUN_AUDIT
ORDER BY START_TIME DESC;

SELECT *
FROM WOODWORKS_DB.CONTROL.PIPELINE_FILE_AUDIT
ORDER BY END_TIME DESC;
```

Verify that files were uploaded:

```bash
az storage blob list \
  --account-name sttimber001 \
  --container-name landing \
  --auth-mode login \
  --query "length(@)" \
  --output tsv
```

The result should be greater than zero.

Check Snowpipe status in Snowflake:

```sql
SELECT SYSTEM$PIPE_STATUS(
    'WOODWORKS_DB.BRONZE.PIPE_SAP_INV_REV'
);
```

Check recent ingestion history:

```sql
SELECT *
FROM TABLE(
    INFORMATION_SCHEMA.COPY_HISTORY(
        TABLE_NAME => 'SAP_INV_REV',
        START_TIME => DATEADD('HOUR', -24, CURRENT_TIMESTAMP())
    )
);
```

Once the Bronze tables have been recreated and ingestion has completed, verify the loaded row counts:

```sql
SELECT COUNT(*) FROM WOODWORKS_DB.BRONZE.SAP_INV_REV;
```

Repeat for the other source tables.

---

## 10. Snowflake Silver and Gold Orchestration

The Snowflake SQL project includes a warehouse refresh procedure that synchronizes
Snowpipe file history, refreshes Silver, and builds Gold. Its task is created suspended
so it cannot start an unattended schedule before you review the account and compute
costs.

After running the SQL setup and validating a manual refresh:

```sql
CALL WOODWORKS_DB.CONTROL.SP_REFRESH_WAREHOUSE();
ALTER TASK WOODWORKS_DB.CONTROL.TASK_REFRESH_WAREHOUSE RESUME;
```

The task checks every 15 minutes. Suspend it when it is not needed:

```sql
ALTER TASK WOODWORKS_DB.CONTROL.TASK_REFRESH_WAREHOUSE SUSPEND;
```

`SP_SYNC_SNOWPIPE_FILE_AUDIT` can only read load-history details available from
Snowflake's `COPY_HISTORY` window when it is called. The audit table preserves
success/failure rows after synchronization. Snowflake exposes load completion time,
not the exact start time, so `START_TIME` is null for Snowpipe file rows.

The repository does not include Azure Data Factory or a Power BI report. The chosen
scope uses Snowflake as orchestrator and provides Gold tables/views for a later
reporting tool.