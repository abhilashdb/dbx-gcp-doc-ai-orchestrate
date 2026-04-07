import base64
import io
import logging
import mimetypes
import os
import httpx
from fastapi import FastAPI, HTTPException, Request, UploadFile, File
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse, JSONResponse, Response
from databricks.sdk import WorkspaceClient

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Doc AI Test UI")

# Databricks SDK uses the app's own service principal credentials automatically
w = WorkspaceClient()

# Resolve backend app URL from the resource binding
_backend_app_name = os.environ.get("BACKEND_API_APP", "doc-ai-extractor")
_backend_url_cache = None


def get_backend_url() -> str:
    global _backend_url_cache
    if not _backend_url_cache:
        backend_app = w.apps.get(name=_backend_app_name)
        _backend_url_cache = backend_app.url
        logger.info("Resolved backend app URL: %s", _backend_url_cache)
    return _backend_url_cache


def get_sp_headers() -> dict:
    """Get auth headers using the app's SP credentials."""
    return w.config.authenticate()


# --- File upload via Databricks Files API ---

@app.post("/upload")
async def upload_file(volume_path: str, file: UploadFile = File(...)):
    """Upload a file to a Databricks Volume path using the app's SP credentials."""
    try:
        file_bytes = await file.read()
        target_path = f"{volume_path}/{file.filename}"
        w.files.upload(target_path, io.BytesIO(file_bytes), overwrite=True)
        return {"status": "uploaded", "file_name": file.filename, "path": target_path}
    except Exception as exc:
        logger.exception("Upload failed")
        raise HTTPException(status_code=500, detail=str(exc))


# --- Serve original files from Volume ---

@app.get("/volume-file")
async def get_volume_file(volume_path: str, file_name: str):
    """Read a file from a Databricks Volume and return it as a data URL for rendering."""
    try:
        target_path = f"{volume_path}/{file_name}"
        resp = w.files.download(target_path)
        file_bytes = resp.contents.read()
        mime_type = mimetypes.guess_type(file_name)[0] or "application/octet-stream"
        b64 = base64.b64encode(file_bytes).decode("ascii")
        return {"data_url": f"data:{mime_type};base64,{b64}", "mime_type": mime_type}
    except Exception as exc:
        logger.warning("Could not read volume file %s/%s: %s", volume_path, file_name, exc)
        raise HTTPException(status_code=404, detail=str(exc))


# --- Proxy all /api/* calls to the backend app ---

@app.api_route("/api/{path:path}", methods=["GET", "POST", "PUT", "DELETE"])
async def proxy_to_backend(path: str, request: Request):
    """Proxy requests to the doc-ai-extractor backend API using SP token."""
    backend_url = get_backend_url()
    url = f"{backend_url}/{path}"
    if request.url.query:
        url = f"{url}?{request.url.query}"

    # Authenticate as the app's SP
    headers = get_sp_headers()
    headers["Content-Type"] = request.headers.get("Content-Type", "application/json")

    body = await request.body()

    async with httpx.AsyncClient(timeout=120.0, follow_redirects=False) as client:
        resp = await client.request(
            method=request.method,
            url=url,
            headers=headers,
            content=body,
        )

    if resp.status_code == 302:
        logger.warning("Backend returned 302 redirect — SP auth may not be working")
        return JSONResponse(
            status_code=502,
            content={"detail": "Backend auth redirect. SP may lack CAN_USE permission."},
        )

    content_type = resp.headers.get("content-type", "")
    if content_type.startswith("application/json"):
        content = resp.json()
    else:
        content = {"raw": resp.text}

    return JSONResponse(status_code=resp.status_code, content=content)


# --- Static files ---

app.mount("/static", StaticFiles(directory="static"), name="static")


@app.get("/")
async def root():
    return FileResponse(
        "static/index.html",
        headers={"Cache-Control": "no-cache, no-store, must-revalidate"},
    )
