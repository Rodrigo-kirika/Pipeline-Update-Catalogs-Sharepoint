"""
Airflow DAG for synchronizing PostgreSQL catalogs with CSV files in SharePoint.

The process retrieves records from the configured catalogs, updates the
corresponding CSV files in SharePoint, and preserves records that exist only in the CSV.
"""

import csv
import io
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import jwt
import psycopg2
import requests
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG
from dotenv import load_dotenv
from psycopg2 import OperationalError, sql


# Configure the .env file path for each environment. If it is not provided,
# the local development path is used.
DEFAULT_DOTENV_PATH = "~/Escritorio/XsGlobalRepos/Pipeline-Catalogs/.env"
load_dotenv(Path(os.getenv("DOTENV_PATH", DEFAULT_DOTENV_PATH)).expanduser())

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


class DatabaseConnector:
    """Manage the PostgreSQL connection and queries."""

    def __init__(self) -> None:
        """Initialize the connection attributes."""
        self.connection = None
        self.cursor = None

    def connect(self) -> None:
        """Open a PostgreSQL connection using environment variables.

        Raises:
            OperationalError: If the connection cannot be established.
            KeyError: If a required environment variable is missing.
        """
        try:
            self.connection = psycopg2.connect(
                user=os.environ["DB_USER"],
                password=os.environ["DB_PASS"],
                host=os.environ["DB_HOST"],
                port=os.environ["DB_PORT"],
                database=os.environ["DB_NAME"],
            )
            self.cursor = self.connection.cursor()
            print("Connected to PostgreSQL database.")
        except OperationalError as error:
            print(f"Error connecting to PostgreSQL database: {error}")
            raise

    def close(self) -> None:
        """Close the cursor and connection if they are open."""
        if self.cursor is not None and not self.cursor.closed:
            self.cursor.close()

        if self.connection is not None and not self.connection.closed:
            self.connection.close()
            print("PostgreSQL connection closed.")

    def get_data_catalog(self, catalog: str) -> tuple[list[str], list[dict[str, Any]]]:
        """Retrieve all columns and rows from a catalog.

        Args:
            catalog: Table name within the catalogs schema.

        Returns:
            A tuple containing the column names and rows represented as dictionaries.

        Raises:
            RuntimeError: If the database connection has not been initialized.
        """