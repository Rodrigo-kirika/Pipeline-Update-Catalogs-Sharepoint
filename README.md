# 📚 XSGlobal Catalog Synchronization Pipeline

> **Apache Airflow · PostgreSQL · Microsoft SharePoint · CSV**

An Apache Airflow pipeline that synchronizes selected PostgreSQL catalogs with their corresponding CSV files stored in a SharePoint document library. It retrieves the current database records, merges them with the existing CSV content, and uploads the updated files back to SharePoint.

---

## 📌 Table of Contents

- [Overview](#-overview)
- [How It Works](#-how-it-works)
- [Catalog-to-File Mapping](#-catalog-to-file-mapping)
- [Catalog Relationships and Current Scope](#-catalog-relationships-and-current-scope)
- [Requirements](#-requirements)
- [Configuration](#-configuration)
- [Installation](#-installation)
- [Running the Pipeline](#-running-the-pipeline)
- [Airflow DAG](#-airflow-dag)
- [Data Synchronization Rules](#-data-synchronization-rules)
- [Troubleshooting](#-troubleshooting)
- [Security Considerations](#-security-considerations)

---

## 🎯 Overview

The purpose of this pipeline is to keep selected catalog CSV files in SharePoint aligned with the corresponding tables in PostgreSQL.

For each configured catalog, the pipeline:

1. Connects to PostgreSQL and SharePoint.
2. Locates the corresponding CSV file in the configured SharePoint folder.
3. Downloads and reads the existing CSV file.
4. Retrieves all records from the corresponding PostgreSQL catalog.
5. Merges database records with the existing CSV records.
6. Uploads the updated CSV content, overwriting the existing file.

The synchronization is performed independently for each configured catalog.

## ⚙️ How It Works

The pipeline is implemented as an Airflow DAG with three sequential tasks:

```mermaid
flowchart TD
    A["🗄️ Test PostgreSQL Connection"] --> B["☁️ Test SharePoint Connection"]
    B --> C["🔄 Synchronize Catalog CSV Files"]
    C --> D["📥 Download Existing CSV"]
    D --> E["🧩 Retrieve Catalog from PostgreSQL"]
    E --> F["🔀 Merge Database and CSV Records"]
    F --> G["📤 Upload Updated CSV to SharePoint"]
```

### Task descriptions

| Task | Description |
|---|---|
| `test_database_connection` | Opens a PostgreSQL connection and executes `SELECT 1` to validate connectivity. |
| `test_sharepoint_connection` | Authenticates with Microsoft Graph and lists the items in the configured SharePoint folder. |
| `sync_catalogs_and_csv_files` | Processes every catalog configured in `FILES_CATALOG_RELATION`, merges its database records with the matching CSV, and uploads the result. |

If a task fails, Airflow applies the retry configuration defined in the DAG.

## 🗂️ Catalog-to-File Mapping

The `FILES_CATALOG_RELATION` dictionary defines which PostgreSQL catalog is synchronized with each SharePoint CSV file.

Current configuration:

| PostgreSQL catalog | Schema | SharePoint CSV file | Record key |
|---|---|---|---|
| `activity` | `xsglobal_catalogs` | `ACTIVITIES_NAIC.csv` | `ACTIVITY_ID` |
| `currency` | `xsglobal_catalogs` | `CURRENCIES.csv` | `CURRENCY_ID` |
| `products` | `xsglobal_catalogs` | `PRODUCTS.csv` | `PRODUCT_ID` |

The mapping is declared in the DAG source code:

```python
CATALOG_SCHEMA = "xsglobal_catalogs"

FILES_CATALOG_RELATION = {
    "activity": {
        "file_name": "ACTIVITIES_NAIC.csv",
        "key_column": "ACTIVITY_ID",
    },
    "currency": {
        "file_name": "CURRENCIES.csv",
        "key_column": "CURRENCY_ID",
    },
    "products": {
        "file_name": "PRODUCTS.csv",
        "key_column": "PRODUCT_ID",
    },
}
```

To add another independently synchronized catalog, add an entry containing its PostgreSQL table name, SharePoint file name, and unique record key. The corresponding CSV must already exist in the configured SharePoint folder.

## 🔗 Catalog Relationships and Current Scope

The PostgreSQL catalogs may be related through foreign keys or other business relationships. However, **the current pipeline does not traverse those relationships or execute SQL `JOIN` operations**.

Each entry in `FILES_CATALOG_RELATION` is processed separately. For example:

- `activity` is read from `xsglobal_catalogs.activity`.
- `currency` is read from `xsglobal_catalogs.currency`.
- `products` is read from `xsglobal_catalogs.products`.

The pipeline uses `SELECT *` against the configured table. Therefore, a CSV receives the columns returned by its own catalog table, provided that the column names match the CSV headers.

If a catalog contains a foreign key such as `ACTIVITY_ID` or `CURRENCY_ID`, the pipeline can synchronize that key when it is present in the table and CSV. It does **not** automatically retrieve descriptive fields from the related catalog.

> **Important:** This README describes the current one-table-per-CSV implementation. Supporting CSV files that require data from multiple related catalogs would require a separate enhancement, such as configurable SQL queries with `JOIN` clauses. That capability is not part of the current implementation.

## 🧰 Requirements

### Software

- **Python** compatible with the installed Apache Airflow environment.
- **Apache Airflow**, including the standard Python operator provider used by the DAG.
- **PostgreSQL** database access.
- **Microsoft SharePoint** document library access through Microsoft Graph.
- A SharePoint application registration configured for client-credentials authentication.

### Python packages

The DAG imports the following external packages:

```text
apache-airflow
apache-airflow-providers-standard
psycopg2
PyJWT
requests
python-dotenv
```

The `csv`, `io`, `os`, `datetime`, `pathlib`, and `typing` modules are part of Python's standard library.

> Install Apache Airflow using the installation instructions and constraints appropriate for your Python version and deployment environment. The exact Airflow version is not specified by the DAG source.

### Access and permissions

The runtime identity must have:

- Network access to the PostgreSQL server.
- Permission to read the configured PostgreSQL schema and tables.
- Microsoft Graph permissions to locate, download, and **update existing files** in the target SharePoint document library.
- Access to the SharePoint site and document library specified in the environment configuration.

Read-only SharePoint permissions are not sufficient because the pipeline uploads the updated CSV content.

## 🔐 Configuration

The pipeline loads environment variables from a `.env` file. You can define a custom file location through `DOTENV_PATH`.

### Environment variables

Create a `.env` file containing the following values:

```dotenv
# PostgreSQL
DB_USER=your_database_user
DB_PASS=your_database_password
DB_HOST=your_database_host
DB_PORT=5432
DB_NAME=your_database_name

# Microsoft 365 / SharePoint
SHAREPOINT_HOSTNAME=your-company.sharepoint.com
SHAREPOINT_SITE_PATH=sites/your-site
M365_TENANT_ID=your-tenant-id
M365_CLIENT_ID=your-application-client-id
VALUE=your-application-client-secret

# SharePoint document library and folder
SHAREPOINT_DRIVE_NAME=your-document-library
SHAREPOINT_FOLDER_PATH=Catalogs-Test

# Optional: custom .env file location
DOTENV_PATH=/absolute/path/to/.env
```

### Variable reference

| Variable | Required | Description |
|---|---:|---|
| `DB_USER` | Yes | PostgreSQL username. |
| `DB_PASS` | Yes | PostgreSQL password. |
| `DB_HOST` | Yes | PostgreSQL server hostname or IP address. |
| `DB_PORT` | Yes | PostgreSQL server port. |
| `DB_NAME` | Yes | PostgreSQL database name. |
| `SHAREPOINT_HOSTNAME` | Yes | SharePoint hostname, for example `company.sharepoint.com`. |
| `SHAREPOINT_SITE_PATH` | Yes | Site path used to locate the SharePoint site, for example `sites/your-site`. |
| `M365_TENANT_ID` | Yes | Microsoft Entra tenant ID. |
| `M365_CLIENT_ID` | Yes | Application (client) ID. |
| `VALUE` | Yes | Application client secret. The current source code reads the client secret from this variable name. |
| `SHAREPOINT_DRIVE_NAME` | Yes | SharePoint document library name. |
| `SHAREPOINT_FOLDER_PATH` | No | Folder path within the document library. Defaults to `Catalogs-Test`. |
| `DOTENV_PATH` | No | Path to the `.env` file. If omitted, the source code uses its configured local development path. |

**Configuration notes**

- `SHAREPOINT_SITE_PATH` should be the site path expected by the Microsoft Graph site URL, without a leading slash.
- `SHAREPOINT_FOLDER_PATH` is relative to the document library. An empty value targets the library root.
- The source currently expects the client secret under `VALUE`. If you rename this variable, update the code accordingly.
- Do not place real credentials in the repository.

## 📦 Installation

### 1. Clone the repository

```bash
git clone <repository-url>
cd <repository-directory>
```

### 2. Prepare the Python environment

Create and activate a virtual environment if you are setting up a local development environment:

```bash
python -m venv .venv
source .venv/bin/activate
```

On Windows PowerShell:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

Install the required packages in the same Python environment used by Airflow:

```bash
pip install apache-airflow-providers-standard psycopg2-binary PyJWT requests python-dotenv
```

Apache Airflow itself must already be installed with a version compatible with the DAG's imports. For production deployments, follow the official Airflow installation procedure and use its constraints file. If your environment uses `psycopg2` rather than `psycopg2-binary`, install the package appropriate for that environment.

### 4. Configure environment variables

Create the `.env` file and populate the variables described in [Configuration](#-configuration).

For a local environment, set `DOTENV_PATH` to the absolute path of that file, or update the default path in the DAG source.

### 5. Add the DAG to Airflow

Copy the DAG Python file into the Airflow DAGs directory configured by `dags_folder`:

```text
<airflow-home>/
└── dags/
    └── pipeline_catalogs.py
```

Airflow scans the DAGs directory and loads the DAG. In a distributed deployment, make sure the DAG file and its dependencies are available to the components that parse or execute it, according to your deployment architecture.

## ▶️ Running the Pipeline

### Option A: Run through the Airflow UI

1. Start the Airflow services according to your deployment.
2. Open the Airflow web interface.
3. Locate the DAG named `Pipeline-Catalogs-XSGlobal-V2`.
4. Enable the DAG if it is paused.
5. Trigger a DAG run.
6. Open the run's task view or logs to monitor each task.

### Option B: Trigger from the command line

The DAG can also be triggered using the Airflow CLI:

```bash
airflow dags trigger Pipeline-Catalogs-XSGlobal-V2
```

To check whether Airflow has loaded the DAG:

```bash
airflow dags list
```

To inspect the DAG structure:

```bash
airflow dags show Pipeline-Catalogs-XSGlobal-V2
```

The CLI commands must be executed in an environment where Airflow is configured and the DAG is available.

## 🕒 Airflow DAG

The current DAG configuration is:

| Setting | Value |
|---|---|
| DAG ID | `Pipeline-Catalogs-XSGlobal-V2` |
| Schedule | `@daily` |
| Start date | `2026-11-30` |
| Catchup | `False` |
| Depends on past | `True` |
| Retries | `1` |
| Retry delay | `2 minutes` |
| Tags | `catalogs` |

Because `depends_on_past=True`, a task instance may wait for the corresponding task in the previous DAG run to succeed before it can proceed. Consider this behavior when manually triggering runs or troubleshooting tasks that remain queued or have no state.

## 🔀 Data Synchronization Rules

The merge operation follows these rules:

1. **The configured key identifies records.** The key column must exist in both the PostgreSQL result and the CSV. Column-name matching ignores letter case and surrounding whitespace.
2. **PostgreSQL values take precedence.** When a database record has a key that already exists in the CSV, matching columns are updated with the database values.
3. **CSV-only records are preserved.** Rows found in the CSV but not in the database are retained.
4. **The CSV header structure is retained.** The output uses the original CSV headers and their order. Database columns without a matching CSV header are not added to the file.
5. **Null database values become empty strings.**
6. **The existing SharePoint file is overwritten.** The pipeline does not create a new file for a missing catalog CSV; it raises an error if the expected file cannot be found.

### Key-column requirement

The current merge implementation builds a dictionary using the configured key column. Consequently, each key should uniquely identify one row in its respective source. Duplicate keys can cause records to be collapsed during merging.

## 🧪 Troubleshooting

| Symptom | Things to check |
|---|---|
| Missing environment variable | Verify that the `.env` file exists, `DOTENV_PATH` points to it, and all required variable names are present. |
| PostgreSQL connection failure | Check database host, port, credentials, network access, and database availability. |
| SharePoint authentication failure | Check the tenant ID, client ID, client secret, application configuration, and Microsoft Graph permissions. |
| SharePoint site or library not found | Verify `SHAREPOINT_HOSTNAME`, `SHAREPOINT_SITE_PATH`, and `SHAREPOINT_DRIVE_NAME`. |
| CSV file not found | Verify the exact file name and `SHAREPOINT_FOLDER_PATH`. File names in the mapping must match the SharePoint items. |
| Key-column validation error | Confirm that the configured key exists in both the database result and CSV headers. |
| Unexpected missing or overwritten rows | Check for duplicate keys and confirm that the configured key uniquely identifies each row. |
| Upload failure | Confirm that the application has permission to update the existing SharePoint files and that the files are not blocked by another process or policy. |
| Task is waiting or has no state | Review the task's previous DAG run because `depends_on_past=True` can prevent a task from proceeding until its previous instance succeeds. Also review scheduler and DAG parsing logs. |

## 🛡️ Security Considerations

- Keep `.env` files and credentials out of version control.
- Use a dedicated application identity and grant only the Microsoft Graph permissions required for the target SharePoint site and files.
- Use a database account with only the required read permissions.
- Store secrets in an approved secret manager or Airflow secrets backend for production deployments rather than relying on a local `.env` file.
- Avoid printing passwords, client secrets, access tokens, or other sensitive values in task logs.
- Restrict access to Airflow logs and the Airflow UI.

---

## 📝 Notes

- The pipeline updates existing CSV files; it does not create missing files.
- The current implementation synchronizes each CSV with one PostgreSQL table. It does not perform cross-catalog joins.
- The pipeline preserves CSV-only records, so it does not implement a strict database-to-CSV mirror that deletes records absent from PostgreSQL.
- Validate the mapping, keys, credentials, and SharePoint permissions in a test environment before enabling production synchronization.
