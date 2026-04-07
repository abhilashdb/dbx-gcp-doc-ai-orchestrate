import asyncio
import base64
import logging
import mimetypes
import os
from contextlib import asynccontextmanager

from databricks.sdk import WorkspaceClient
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from background import AsyncPollWorker
from config import Config, load_config
from db import Database
from docai_client import DocAIClient
from gcs_client import GCSClient
from models import (
    AsyncExtractRequest,
    AsyncExtractResponse,
    ErrorResponse,
    FileResult,
    ResultResponse,
    StartRequest,
    StartResponse,
    StatusResponse,
    SyncExtractRequest,
    SyncExtractResponse,
)

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s"
)
logger = logging.getLogger(__name__)

# Global singletons — initialized in lifespan
config: Config
db: Database
docai: DocAIClient
gcs: GCSClient
poll_worker: AsyncPollWorker
sync_semaphore: asyncio.Semaphore
ws: WorkspaceClient


@asynccontextmanager
async def lifespan(app: FastAPI):
    global config, db, docai, gcs, poll_worker, sync_semaphore, ws

    config = load_config()
    db = Database(config)
    db.verify_schema()
    docai = DocAIClient(config)
    gcs = GCSClient(config)
    sync_semaphore = asyncio.Semaphore(config.concurrency.max_concurrent_sync)
    ws = WorkspaceClient()

    poll_worker = AsyncPollWorker(config, db, docai, gcs)
    await poll_worker.start()

    logger.info("App started (size=%s)", config.app_size)
    yield

    await poll_worker.stop()
    db.close()
    logger.info("App shut down")


app = FastAPI(
    title="Document AI Extraction Service",
    description="Abstraction layer over GCP Document AI with sync/async processing",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ---- Endpoints ----


@app.get("/requests")
async def list_requests(status: str = None, since_hours: int = 24):
    """List requests, optionally filtered by status. Defaults to last 24 hours."""
    rows = db.list_requests(status=status, since_hours=since_hours)
    # Convert UUIDs and datetimes to strings for JSON
    for r in rows:
        r["request_id"] = str(r["request_id"])
        r["created_at"] = r["created_at"].isoformat()
        r["updated_at"] = r["updated_at"].isoformat()
    return {"requests": rows, "count": len(rows)}


@app.post("/requests/start", response_model=StartResponse)
async def start_request(body: StartRequest):
    volume_dir = f"{config.volume_path}/placeholder"
    request_id = db.create_request(body.source_system, body.doc_type, volume_dir)

    volume_dir = f"{config.volume_path}/{request_id}"
    # No mkdir needed — UC Volume paths are created implicitly on file upload
    db.update_request(request_id, volume_path=volume_dir)

    return StartResponse(request_id=request_id, upload_volume_path=volume_dir)


@app.post(
    "/extract/sync",
    response_model=SyncExtractResponse,
    responses={429: {"model": ErrorResponse}},
)
async def extract_sync(body: SyncExtractRequest):
    req = db.get_request(body.request_id)
    if not req:
        raise HTTPException(status_code=404, detail="Request not found")
    if req["status"] != "CREATED":
        raise HTTPException(
            status_code=400,
            detail=f"Request status is {req['status']}, expected CREATED",
        )

    # Check semaphore availability without blocking
    if sync_semaphore.locked() and sync_semaphore._value == 0:
        return JSONResponse(
            status_code=429,
            content={"detail": "Sync processing at capacity. Retry later."},
            headers={"Retry-After": "10"},
        )

    async with sync_semaphore:
        file_path = f"{req['volume_path']}/{body.file_name}"

        db.update_request(body.request_id, status="PROCESSING", mode="sync", file_count=1)

        try:
            resp = ws.files.download(file_path)
            file_bytes = resp.contents.read()

            result = await asyncio.get_event_loop().run_in_executor(
                None, docai.process_sync, file_bytes, body.file_name
            )

            page_count = len(result.get("pages", []))
            db.insert_result(body.request_id, body.file_name, result, page_count)
            db.update_request(body.request_id, status="COMPLETED")

            return SyncExtractResponse(
                request_id=body.request_id, status="COMPLETED", document=result
            )
        except Exception as exc:
            db.update_request(
                body.request_id, status="FAILED", error_detail=str(exc)
            )
            raise HTTPException(status_code=500, detail=str(exc))


@app.post(
    "/extract/async",
    response_model=AsyncExtractResponse,
    responses={429: {"model": ErrorResponse}},
)
async def extract_async(body: AsyncExtractRequest):
    req = db.get_request(body.request_id)
    if not req:
        raise HTTPException(status_code=404, detail="Request not found")
    if req["status"] != "CREATED":
        raise HTTPException(
            status_code=400,
            detail=f"Request status is {req['status']}, expected CREATED",
        )

    # Check async capacity
    inflight = db.count_inflight_async()
    max_async = config.concurrency.max_concurrent_async
    if inflight >= max_async:
        return JSONResponse(
            status_code=429,
            content={
                "detail": f"Async processing at capacity ({inflight}/{max_async}). Retry later."
            },
            headers={"Retry-After": "30"},
        )

    volume_dir = req["volume_path"]
    gcs_input_prefix = f"doc-ai-requests/{body.request_id}/input/"
    gcs_output_prefix = f"doc-ai-requests/{body.request_id}/output/"

    try:
        # Upload files from Volume to GCS
        uploaded = await asyncio.get_event_loop().run_in_executor(
            None, gcs.upload_files_from_volume, volume_dir, gcs_input_prefix, ws
        )
        logger.info(
            "Request %s: uploaded %d files to GCS: %s",
            body.request_id, len(uploaded), uploaded,
        )

        # Verify files exist in GCS
        gcs_blobs = await asyncio.get_event_loop().run_in_executor(
            None, gcs.list_blobs, gcs_input_prefix
        )
        logger.info(
            "Request %s: verified %d blobs in GCS: %s",
            body.request_id, len(gcs_blobs), gcs_blobs,
        )

        gcs_output_uri = f"gs://{config.gcs_bucket}/{gcs_output_prefix}"

        # Start batch processing with explicit file URIs
        operation_id = await asyncio.get_event_loop().run_in_executor(
            None, docai.batch_process_async, uploaded, gcs_output_uri
        )
        logger.info(
            "Request %s: batch process started, operation=%s",
            body.request_id, operation_id,
        )

        gcs_input_uri = f"gs://{config.gcs_bucket}/{gcs_input_prefix}"
        db.update_request(
            body.request_id,
            status="PROCESSING",
            mode="async",
            file_count=len(uploaded),
            gcs_input_path=gcs_input_uri,
            gcs_output_path=gcs_output_uri,
            operation_id=operation_id,
        )

        return AsyncExtractResponse(
            request_id=body.request_id,
            status="PROCESSING",
            operation_id=operation_id,
            gcs_input_path=gcs_input_uri,
        )
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except Exception as exc:
        db.update_request(
            body.request_id, status="FAILED", error_detail=str(exc)
        )
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/requests/{request_id}/status", response_model=StatusResponse)
async def get_status(request_id: str):
    req = db.get_request(request_id)
    if not req:
        raise HTTPException(status_code=404, detail="Request not found")

    # Build GCP Console link for the Doc AI operation
    operation_id = req.get("operation_id")
    console_url = None
    if operation_id:
        console_url = f"https://console.cloud.google.com/ai/document-ai/locations/{config.gcp_location}/processors/{config.gcp_processor_id}?project={config.gcp_project_id}"

    # Calculate duration
    duration = None
    if req["status"] in ("COMPLETED", "FAILED"):
        delta = req["updated_at"] - req["created_at"]
        duration = round(delta.total_seconds(), 1)

    return StatusResponse(
        request_id=str(req["request_id"]),
        status=req["status"],
        created_at=req["created_at"],
        updated_at=req["updated_at"],
        mode=req.get("mode"),
        volume_path=req.get("volume_path"),
        operation_id=operation_id,
        operation_console_url=console_url,
        duration_seconds=duration,
        gcs_input_path=req.get("gcs_input_path"),
        gcs_output_path=req.get("gcs_output_path"),
        error_detail=req.get("error_detail"),
        file_count=req.get("file_count"),
        retry_count=req.get("retry_count"),
    )


@app.get(
    "/requests/{request_id}/result",
    response_model=ResultResponse,
    responses={404: {"model": ErrorResponse}},
)
async def get_result(request_id: str):
    req = db.get_request(request_id)
    if not req:
        raise HTTPException(status_code=404, detail="Request not found")
    if req["status"] != "COMPLETED":
        raise HTTPException(
            status_code=400,
            detail=f"Request status is {req['status']}, results only available when COMPLETED",
        )

    rows = db.get_results(request_id)
    if not rows:
        raise HTTPException(status_code=404, detail="No results found")

    results = [
        FileResult(
            file_name=r["file_name"],
            extracted_json=r["extracted_json"],
            page_count=r.get("page_count"),
        )
        for r in rows
    ]
    return ResultResponse(
        request_id=request_id, status="COMPLETED", results=results
    )


@app.post("/requests/{request_id}/reprocess")
async def reprocess_request(request_id: str):
    """Re-trigger extraction for a FAILED or COMPLETED request.

    If the previous attempt was async and files are still in GCS, re-submits
    directly to Doc AI. Otherwise resets to CREATED for manual re-submission.
    """
    req = db.get_request(request_id)
    if not req:
        raise HTTPException(status_code=404, detail="Request not found")
    if req["status"] not in ("FAILED", "COMPLETED"):
        raise HTTPException(
            status_code=400,
            detail=f"Can only reprocess FAILED or COMPLETED requests, got {req['status']}",
        )

    # Clear old results before reprocessing
    db.delete_results(request_id)

    prev_mode = req.get("mode")
    prev_gcs_input = req.get("gcs_input_path")

    # If previous attempt was async and we have GCS input, re-trigger directly
    if prev_mode == "async" and prev_gcs_input:
        try:
            # List files still in GCS from previous upload
            gcs_prefix = prev_gcs_input.replace(f"gs://{config.gcs_bucket}/", "")
            blob_names = await asyncio.get_event_loop().run_in_executor(
                None, gcs.list_blobs, gcs_prefix
            )
            gcs_uris = [f"gs://{config.gcs_bucket}/{b}" for b in blob_names if not b.endswith("/")]

            if not gcs_uris:
                raise FileNotFoundError("No files found in GCS from previous upload")

            gcs_output_prefix = f"doc-ai-requests/{request_id}/output-reprocess/"
            gcs_output_uri = f"gs://{config.gcs_bucket}/{gcs_output_prefix}"

            operation_id = await asyncio.get_event_loop().run_in_executor(
                None, docai.batch_process_async, gcs_uris, gcs_output_uri
            )

            db.update_request(
                request_id,
                status="PROCESSING",
                mode="async",
                operation_id=operation_id,
                gcs_output_path=gcs_output_uri,
                error_detail=None,
                retry_count=0,
            )
            logger.info("Request %s reprocessed, new operation=%s", request_id, operation_id)
            return {
                "request_id": request_id,
                "status": "PROCESSING",
                "operation_id": operation_id,
                "files_reprocessed": len(gcs_uris),
            }
        except Exception as exc:
            logger.exception("Reprocess failed for %s", request_id)
            raise HTTPException(status_code=500, detail=str(exc))

    # Otherwise reset to CREATED for manual re-submission
    db.update_request(
        request_id,
        status="CREATED",
        mode=None,
        operation_id=None,
        gcs_input_path=None,
        gcs_output_path=None,
        error_detail=None,
        retry_count=0,
    )
    logger.info("Request %s reset to CREATED for reprocessing", request_id)
    return {"request_id": request_id, "status": "CREATED"}


@app.get("/requests/{request_id}/debug")
async def debug_request(request_id: str):
    """Return stored result structure for debugging — shows page/element keys and sample bbox."""
    req = db.get_request(request_id)
    if not req:
        raise HTTPException(status_code=404, detail="Request not found")

    rows = db.get_results(request_id)
    debug_info = []
    for r in rows:
        ej = r["extracted_json"]
        pages_info = []
        for i, page in enumerate((ej or {}).get("pages", [])):
            sample = {}
            for layer in ["blocks", "paragraphs", "lines", "tokens"]:
                items = page.get(layer, [])
                sample[layer] = {
                    "count": len(items),
                    "first_keys": list(items[0].keys()) if items else [],
                    "has_bbox": bool(items and "bbox" in items[0]) if items else False,
                    "first_bbox": items[0].get("bbox") if items and "bbox" in items[0] else None,
                }
            pages_info.append({"page_number": page.get("page_number"), **sample})

        debug_info.append({
            "file_name": r["file_name"],
            "top_keys": list((ej or {}).keys()),
            "page_count": len((ej or {}).get("pages", [])),
            "pages": pages_info,
        })

    return {"request_id": request_id, "mode": req.get("mode"), "results": debug_info}


@app.get("/requests/{request_id}/check-operation")
async def check_operation_status(request_id: str):
    """Directly check the Doc AI operation status for a request. Bypasses the background poller."""
    req = db.get_request(request_id)
    if not req:
        raise HTTPException(status_code=404, detail="Request not found")
    operation_id = req.get("operation_id")
    if not operation_id:
        raise HTTPException(status_code=400, detail="No operation_id on this request")

    try:
        result = await asyncio.get_event_loop().run_in_executor(
            None, docai.check_operation, operation_id
        )
        return {
            "request_id": request_id,
            "operation_id": operation_id,
            "operation_result": result,
        }
    except Exception as exc:
        return {
            "request_id": request_id,
            "operation_id": operation_id,
            "error": str(exc),
        }


@app.get("/requests/{request_id}/file/{file_name:path}")
async def get_request_file(request_id: str, file_name: str):
    """Serve an original file from the request's volume path as a base64 data URL."""
    req = db.get_request(request_id)
    if not req:
        raise HTTPException(status_code=404, detail="Request not found")
    volume_path = req.get("volume_path")
    if not volume_path:
        raise HTTPException(status_code=404, detail="No volume path for this request")

    try:
        target_path = f"{volume_path}/{file_name}"
        resp = ws.files.download(target_path)
        file_bytes = resp.contents.read()
        mime_type = mimetypes.guess_type(file_name)[0] or "application/octet-stream"
        b64 = base64.b64encode(file_bytes).decode("ascii")
        return {"data_url": f"data:{mime_type};base64,{b64}", "mime_type": mime_type}
    except Exception as exc:
        raise HTTPException(status_code=404, detail=f"File not found: {exc}")


@app.get("/health")
async def health():
    worker_health = poll_worker.health
    overall = "ok" if worker_health["alive"] else "degraded"
    return {
        "status": overall,
        "app_size": config.app_size,
        "poll_worker": worker_health,
    }
