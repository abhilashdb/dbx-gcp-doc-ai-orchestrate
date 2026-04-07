import logging
from concurrent.futures import ThreadPoolExecutor, as_completed

from databricks.sdk import WorkspaceClient
from google.cloud import storage

from config import Config

logger = logging.getLogger(__name__)


class GCSClient:
    def __init__(self, config: Config):
        self._bucket_name = config.gcs_bucket
        self._max_workers = config.concurrency.max_gcs_upload_workers
        from docai_client import _get_credentials

        credentials = _get_credentials(config)
        self._client = storage.Client(
            project=config.gcp_project_id, credentials=credentials
        )
        self._bucket = self._client.bucket(self._bucket_name)

    def upload_files_from_volume(
        self, volume_dir: str, gcs_prefix: str, ws: WorkspaceClient
    ) -> list[str]:
        """Upload all files from a UC Volume directory to GCS.

        Reads files via the Databricks SDK Files API.
        Returns list of GCS URIs uploaded.
        """
        # List files in the volume directory via SDK
        entries = list(ws.files.list_directory_contents(volume_dir))
        files = [e for e in entries if not e.is_directory]
        if not files:
            raise FileNotFoundError(f"No files found in {volume_dir}")

        uploaded = []

        def _upload_one(entry) -> str:
            file_name = entry.name
            file_path = f"{volume_dir}/{file_name}"
            # Download from volume
            resp = ws.files.download(file_path)
            file_bytes = resp.contents.read()
            # Upload to GCS
            blob_path = f"{gcs_prefix}{file_name}"
            blob = self._bucket.blob(blob_path)
            blob.upload_from_string(file_bytes)
            gcs_uri = f"gs://{self._bucket_name}/{blob_path}"
            logger.info("Uploaded %s -> %s", file_path, gcs_uri)
            return gcs_uri

        with ThreadPoolExecutor(max_workers=self._max_workers) as executor:
            futures = {
                executor.submit(_upload_one, f): f.name for f in files
            }
            for future in as_completed(futures):
                file_name = futures[future]
                try:
                    uri = future.result()
                    uploaded.append(uri)
                except Exception:
                    logger.exception("Failed to upload %s", file_name)
                    raise

        return uploaded

    def read_json_from_gcs(self, gcs_uri: str) -> dict:
        """Read a JSON file from GCS and return parsed content."""
        import json

        path = gcs_uri.replace(f"gs://{self._bucket_name}/", "")
        blob = self._bucket.blob(path)
        content = blob.download_as_text()
        return json.loads(content)

    def list_blobs(self, prefix: str) -> list[str]:
        """List all blob names under a prefix."""
        blobs = self._client.list_blobs(self._bucket_name, prefix=prefix)
        return [b.name for b in blobs]
