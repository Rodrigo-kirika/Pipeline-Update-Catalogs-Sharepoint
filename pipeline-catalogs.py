import textwrap
from datetime import datetime,timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

import jwt
import requests
from typing import Optional
from io import BytesIO

class SharepointConnector:
    __scope = "https://graph.microsoft.com/.default"
    __grante_type = "client_credentials"
    __token_url = "https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
    __base_url = "https://graph.microsoft.com/v1.0/sites/{hostname}:/sites/{site_path}"
    __base_drives_url = "https://graph.microsoft.com/v1.0/sites/{site_id}/drives"
    __folder_base_url = "https://graph.microsoft.com/v1.0/drives/{target_drive_id}/root:{folder_path}:/children"
    __signed_url_attr = "@microsoft.graph.downloadUrl"

    def __init__(
        self,
        hostname: str,
        site_path: str,
        tenant_id: str,
        client_id: str,
        client_secret: str,
        value: str
    ):
        
        self.__hostname = hostname
        self.__site_path = site_path
        self.__tenant_id = tenant_id
        self.__client_id = client_id
        self.__client_secret = client_secret
        self.__value = value

        self.__site_url = self.__base_url.format(
            hostname=self.__hostname,
            site_path=self.__site_path,
        )

        self.__token_payload = dict(
            client_id=self.__client_id,
            client_secret=self.__value,
            scope=self.__scope,
            grant_type=self.__grante_type,
        )

        self.__token_url = self.__token_url.format(tenant_id=self.__tenant_id)
        self.__token = None
        self.__drives = dict()

    def get_site_data(self) -> None:
        self.__get_token()
        site_response = requests.get(self.__site_url, headers=self.__headers)

        self.__json_site_data = site_response.json()
        self.__site_id = self.__json_site_data.get("id")
        self.__base_drives_url = self.__base_drives_url.format(site_id=self.__site_id)

        drives_response = requests.get(self.__base_drives_url, headers=self.__headers)

        json_dirives = drives_response.json()

        for drive in json_dirives.get("value"):
            name = drive["name"]
            _id = drive["id"]
            self.__drives[name] = _id

    def download_file(
        self,
        drive_name: str,
        path: str,
        file_name: str,
        destination: Optional[str] = None
    ) -> Optional[BytesIO]:
        
        file_metadata = self.get_file_metadata(drive_name, path, file_name)
        download_url = file_metadata.get(self.__signed_url_attr)
        data = requests.get(download_url).content

        if destination:
            with open(destination, "wb+") as f:
                f.write(data)
        else:
            return BytesIO(data)

    def get_file_metadata(self, drive_name: str, path: str, file_name: str) -> dict:

        files_data = self.enumerate_folder_files(drive_name, path)
        for file in files_data.get("value"):
            if file.get("name") == file_name:
                return file
        return None

    def enumerate_folder_files(self, drive_name: str, path: str) -> dict[str, dict]:

        if drive_name is None:
            raise Exception(f"Driver: {drive_name} not in Sharepoint")

        if self.__drives == dict():
            self.get_site_data()

        self.__get_token()

        drive_id = self.__drives.get(drive_name)

        if path:
            folder_url = self.__folder_base_url.format(
                target_drive_id=drive_id,
                folder_path=f"/{path}",
            )
        else:
            folder_url = (
                f"https://graph.microsoft.com/v1.0/"
                f"drives/{drive_id}/root/children"
            )

        folder_response = requests.get(
            folder_url,
            headers=self.__headers,
        )

        folder_response.raise_for_status()

        return folder_response.json()

    def __get_token(self) -> None:
        if self.__verify_token():
            return

        response = requests.post(self.__token_url, data=self.__token_payload)

        response_data = response.json()

        self.__token = response_data["access_token"]
        self.__headers = dict(
            Authorization=f"Bearer {self.__token}", Accept="application/json"
        )

    def __verify_token(self) -> bool:
        """Checks whether the current access token exists and has not expired.

        Decodes the JWT access token without verifying its signature and
        compares the token's expiration timestamp against the current UTC time.

        Returns:
            bool: True if the token exists and is still valid; otherwise, False.

        Raises:
            jwt.DecodeError: If the token cannot be decoded.
            KeyError: If the token payload does not contain the ``exp`` claim.
        """

        if self.__token is None:
            return False

        payload = jwt.decode(self.__token, options=dict(verify_signature=False))

        expiration = datetime.fromtimestamp(
            payload["exp"],
            tz=timezone.utc,
        )

        return datetime.now(timezone.utc) < expiration


with DAG(
    "Pipeline-Catalogs-XSGlobal",
    default_args={
        "depends_on_past": True,
        "retries":1,
        "retry_delay": timedelta(minutes=2)
    },
    description="Pipeline to update catalogs of the XSGlobal in the DB, execute process ETL for update catalogs.",
    schedule="@daily",
    start_date=datetime(2026,11,30),
    catchup=False,
    tags=["catalogs"]
) as dag:

    t1 = BashOperator(
        task_id="print_date",
        bash_command="date"
    )