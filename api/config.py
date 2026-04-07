import os
from dataclasses import dataclass


@dataclass(frozen=True)
class ConcurrencyConfig:
    max_concurrent_sync: int
    max_concurrent_async: int
    max_gcs_upload_workers: int
    poll_interval_seconds: int
    stale_threshold_minutes: int
    max_retries: int


SIZING = {
    "small": ConcurrencyConfig(
        max_concurrent_sync=2,
        max_concurrent_async=3,
        max_gcs_upload_workers=2,
        poll_interval_seconds=15,
        stale_threshold_minutes=30,
        max_retries=3,
    ),
    "medium": ConcurrencyConfig(
        max_concurrent_sync=5,
        max_concurrent_async=8,
        max_gcs_upload_workers=4,
        poll_interval_seconds=10,
        stale_threshold_minutes=30,
        max_retries=3,
    ),
}


@dataclass(frozen=True)
class Config:
    # GCP
    gcp_project_id: str
    gcp_location: str
    gcp_processor_id: str
    gcp_processor_version: str
    gcs_bucket: str
    gcp_sa_key_json: str  # SA key JSON: raw JSON string, base64-encoded, or file path

    # Databricks
    volume_path: str
    app_size: str

    # Lakebase (populated from Databricks Apps resource binding)
    lakebase_host: str
    lakebase_port: int
    lakebase_database: str
    lakebase_user: str
    lakebase_password: str

    # Concurrency (derived from app_size)
    concurrency: ConcurrencyConfig

    @property
    def processor_name(self) -> str:
        return (
            f"projects/{self.gcp_project_id}/locations/{self.gcp_location}"
            f"/processors/{self.gcp_processor_id}"
            f"/processorVersions/{self.gcp_processor_version}"
        )


def load_config() -> Config:
    app_size = os.environ.get("APP_SIZE", "small").lower()
    concurrency = SIZING.get(app_size, SIZING["small"])

    # Databricks Apps resource binding uses: <RESOURCE_TYPE>_<RESOURCE_NAME>_<FIELD>
    lb_prefix = "LAKEBASE_DOC_AI_LAKEBASE"

    return Config(
        gcp_project_id=os.environ["GCP_PROJECT_ID"],
        gcp_location=os.environ.get("GCP_LOCATION", "us"),
        gcp_processor_id=os.environ["GCP_PROCESSOR_ID"],
        gcp_processor_version=os.environ["GCP_PROCESSOR_VERSION"],
        gcs_bucket=os.environ["GCS_BUCKET"],
        gcp_sa_key_json=os.environ["GCP_SA_KEY_JSON"],
        volume_path=os.environ.get(
            "VOLUME_PATH", "/Volumes/<catalog>/<schema>/<volume>"
        ),
        app_size=app_size,
        # Fallback chain: resource binding -> PG* standard vars -> empty
        lakebase_host=os.environ.get(f"{lb_prefix}_HOST", os.environ.get("PGHOST", "")),
        lakebase_port=int(os.environ.get(f"{lb_prefix}_PORT", os.environ.get("PGPORT", "5432"))),
        lakebase_database=os.environ.get(f"{lb_prefix}_DATABASE", os.environ.get("PGDATABASE", "")),
        lakebase_user=os.environ.get(f"{lb_prefix}_USER", os.environ.get("PGUSER", "")),
        lakebase_password=os.environ.get(f"{lb_prefix}_PASSWORD", os.environ.get("LAKEBASE_PASSWORD", os.environ.get("PGPASSWORD", ""))),
        concurrency=concurrency,
    )
