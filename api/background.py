import asyncio
import logging
from datetime import datetime, timezone

from config import Config
from db import Database
from docai_client import DocAIClient, normalize_raw_document_json
from gcs_client import GCSClient

logger = logging.getLogger(__name__)


class AsyncPollWorker:
    """Background worker that polls pending Doc AI async operations
    and writes results to Lakebase. Recovers in-flight work on startup."""

    def __init__(
        self, config: Config, db: Database, docai: DocAIClient, gcs: GCSClient
    ):
        self._config = config
        self._db = db
        self._docai = docai
        self._gcs = gcs
        self._task: asyncio.Task | None = None
        self._last_poll_at: datetime | None = None
        self._last_poll_error: str | None = None
        self._polls_completed: int = 0

    async def start(self):
        inflight = self._db.get_processing_async_requests()
        if inflight:
            logger.info(
                "Startup recovery: found %d in-flight async requests", len(inflight)
            )
        self._task = asyncio.create_task(self._poll_loop())
        logger.info("Background poll worker started")

    async def stop(self):
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            logger.info("Background poll worker stopped")

    @property
    def health(self) -> dict:
        task_alive = self._task is not None and not self._task.done()
        return {
            "alive": task_alive,
            "last_poll_at": self._last_poll_at.isoformat() if self._last_poll_at else None,
            "last_poll_error": self._last_poll_error,
            "polls_completed": self._polls_completed,
        }

    async def _poll_loop(self):
        interval = self._config.concurrency.poll_interval_seconds
        while True:
            try:
                await self._poll_once()
                self._last_poll_error = None
            except Exception as exc:
                self._last_poll_error = str(exc)
                logger.exception("Error in poll loop iteration")
            self._last_poll_at = datetime.now(timezone.utc)
            self._polls_completed += 1
            await asyncio.sleep(interval)

    async def _poll_once(self):
        requests = self._db.get_processing_async_requests()
        if not requests:
            return

        stale_minutes = self._config.concurrency.stale_threshold_minutes
        max_retries = self._config.concurrency.max_retries
        now = datetime.now(timezone.utc)

        for req in requests:
            request_id = str(req["request_id"])
            operation_id = req.get("operation_id")

            if not operation_id:
                logger.warning("Request %s has no operation_id, skipping", request_id)
                continue

            # Check for stale requests
            updated_at = req["updated_at"]
            if updated_at.tzinfo is None:
                updated_at = updated_at.replace(tzinfo=timezone.utc)
            age_minutes = (now - updated_at).total_seconds() / 60
            if age_minutes > stale_minutes:
                logger.warning(
                    "Request %s stuck for %.0f min (threshold: %d min)",
                    request_id,
                    age_minutes,
                    stale_minutes,
                )

            try:
                result = self._docai.check_operation(operation_id)
            except Exception as exc:
                retry_count = req.get("retry_count", 0) + 1
                if retry_count >= max_retries:
                    self._db.update_request(
                        request_id,
                        status="FAILED",
                        error_detail=f"Polling failed after {max_retries} retries: {exc}",
                        retry_count=retry_count,
                    )
                    logger.error(
                        "Request %s failed after %d retries", request_id, max_retries
                    )
                else:
                    self._db.update_request(request_id, retry_count=retry_count)
                    logger.warning(
                        "Request %s poll error (retry %d/%d): %s",
                        request_id,
                        retry_count,
                        max_retries,
                        exc,
                    )
                continue

            if not result["done"]:
                continue

            if result["success"]:
                await self._store_results(request_id, req, result["statuses"])
                self._db.update_request(request_id, status="COMPLETED")
                logger.info("Request %s completed successfully", request_id)
            else:
                # Still try to store any successful individual results
                if result.get("statuses"):
                    await self._store_results(request_id, req, result["statuses"])
                self._db.update_request(
                    request_id,
                    status="FAILED",
                    error_detail=result.get("error", "Unknown error"),
                )
                logger.error("Request %s failed: %s", request_id, result.get("error"))

    async def _store_results(
        self, request_id: str, req: dict, statuses: list[dict]
    ) -> None:
        """Read output JSONs from GCS and store in Lakebase results table."""
        for status in statuses:
            if status["status_code"] != 0:
                logger.warning(
                    "File %s failed: %s",
                    status["input_gcs_source"],
                    status["status_message"],
                )
                continue

            output_dest = status["output_gcs_destination"]
            # Doc AI writes output JSON files under the destination prefix
            blobs = self._gcs.list_blobs(
                output_dest.replace(f"gs://{self._config.gcs_bucket}/", "")
            )

            for blob_name in blobs:
                if not blob_name.endswith(".json"):
                    continue
                try:
                    raw_json = self._gcs.read_json_from_gcs(
                        f"gs://{self._config.gcs_bucket}/{blob_name}"
                    )
                    doc_json = normalize_raw_document_json(raw_json)

                    input_source = status.get("input_gcs_source", "")
                    file_name = input_source.rsplit("/", 1)[-1] if input_source else blob_name

                    page_count = len(doc_json.get("pages", []))
                    self._db.insert_result(
                        request_id=request_id,
                        file_name=file_name,
                        extracted_json=doc_json,
                        page_count=page_count,
                    )
                except Exception:
                    logger.exception(
                        "Failed to store result for blob %s", blob_name
                    )
