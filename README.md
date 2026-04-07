# Document AI Extraction Service

An abstraction layer over GCP Document AI, deployed as Databricks Apps (FastAPI), with request lifecycle management in Lakebase and a test UI for exercising both sync and async extraction workflows.

## Architecture

```
                         +-----------------+
                         |   Test UI App   |
                         | (doc-ai-tester) |
                         +--------+--------+
                                  | /api/* proxy (SP auth)
                                  v
+-------------+        +-------------------+        +------------------+
| UC Volume   |------->|  Backend API App  |------->| GCP Document AI  |
| (staging)   |  files | (doc-ai-extractor)|  gRPC  | (batch / sync)   |
+-------------+        +--------+----------+        +------------------+
                                 |                           |
                        +--------+--------+         +--------+--------+
                        |   Lakebase      |         |   GCS Bucket    |
                        |  (PostgreSQL)   |         | (async staging) |
                        +-----------------+         +-----------------+
```

## Project Structure

```
doc-ai/
  api/                    # Backend extraction service (Databricks App)
    app.py                # FastAPI endpoints
    app.yaml              # App manifest with env vars and secrets
    background.py         # Async poll worker (LRO polling, result storage)
    config.py             # Environment config with t-shirt sizing
    db.py                 # Lakebase CRUD (requests + results tables)
    docai_client.py       # GCP Document AI client (sync, batch, LRO check)
    gcs_client.py         # GCS upload/download via service account
    models.py             # Pydantic request/response models
    requirements.txt

  app/                    # Test UI (Databricks App)
    app.py                # Proxy + file upload via SP credentials
    app.yaml              # App manifest (backend-api resource binding)
    requirements.txt
    static/
      index.html          # Single-page test UI

  migrations/
    001_init.sql          # Lakebase schema DDL (run separately)

  databricks.yml          # DABs bundle for backend app
```

---

## Backend API (`api/`)

### Request Lifecycle

Every extraction follows a request lifecycle managed in Lakebase:

```
CREATED  -->  PROCESSING  -->  COMPLETED
                  |
                  +--------->  FAILED
```

1. **CREATED** - Client calls `POST /requests/start` to get a `request_id` and a volume upload path
2. **PROCESSING** - Client submits for extraction (sync or async); files are being processed
3. **COMPLETED** - Extraction finished; results stored in Lakebase `results` table
4. **FAILED** - Extraction failed; `error_detail` captures the reason

### Sync Extraction

Single-document, inline processing. Best for low-latency, one-off extractions.

1. Client uploads file to UC Volume at the path returned by `/requests/start`
2. Client calls `POST /extract/sync` with `request_id` and `file_name`
3. Backend reads the file from the volume via Databricks SDK (`ws.files.download`)
4. Sends the file bytes directly to Doc AI `process_document` (gRPC, synchronous)
5. Stores the structured result in Lakebase and returns it in the response

Concurrency is gated by an `asyncio.Semaphore`. Returns HTTP 429 when at capacity.

### Async Extraction

Multi-document batch processing. Best for bulk extraction.

1. Client uploads one or more files to the UC Volume
2. Client calls `POST /extract/async` with `request_id`
3. Backend:
   - Reads files from the volume via Databricks SDK
   - Uploads them to a GCS prefix (`doc-ai-requests/{request_id}/input/`)
   - Calls Doc AI `batch_process_documents` which returns an **operation ID** (LRO)
   - Stores the operation ID in Lakebase and returns immediately
4. **Background poll worker** (`AsyncPollWorker`) runs on a loop:
   - Every N seconds (configurable), queries Lakebase for all `PROCESSING` async requests
   - For each, calls `check_operation(operation_id)` - a lightweight gRPC status check
   - When done: reads output JSON from GCS, normalizes the structure, stores results in Lakebase
   - Handles retries (up to `max_retries`) and stale request detection

No thread is held open with Doc AI. The batch job runs entirely on Google's infrastructure. The app only polls for completion.

### Crash Recovery

On app restart, the poll worker queries Lakebase for any `PROCESSING` async requests and resumes polling their operations. No work is lost.

### Reprocessing

`POST /requests/{id}/reprocess` allows re-triggering extraction for `FAILED` or `COMPLETED` requests:
- If the previous attempt was async and files still exist in GCS, re-submits directly to Doc AI (no re-upload needed)
- Otherwise resets the request to `CREATED` for manual re-submission
- Old results are cleared before reprocessing

### Concurrency Limits

Configured by `APP_SIZE` environment variable:

| Setting | Small | Medium |
|---|---|---|
| Max concurrent sync | 2 | 5 |
| Max concurrent async | 3 | 8 |
| GCS upload workers | 2 | 4 |
| Poll interval | 15s | 10s |
| Stale threshold | 30 min | 30 min |
| Max poll retries | 3 | 3 |

### API Endpoints

| Method | Path | Description |
|---|---|---|
| `POST` | `/requests/start` | Create a new request, get volume upload path |
| `POST` | `/extract/sync` | Synchronous single-doc extraction |
| `POST` | `/extract/async` | Start async batch extraction |
| `GET` | `/requests` | List requests (filter by `status`, `since_hours`) |
| `GET` | `/requests/{id}/status` | Get request status, duration, operation details |
| `GET` | `/requests/{id}/result` | Get extraction results (COMPLETED only) |
| `GET` | `/requests/{id}/file/{name}` | Serve original file from volume (base64 data URL) |
| `POST` | `/requests/{id}/reprocess` | Re-trigger extraction |
| `GET` | `/requests/{id}/check-operation` | Direct Doc AI operation status check |
| `GET` | `/requests/{id}/debug` | Debug view of stored result structure |
| `GET` | `/health` | App health + poll worker status |

### Data Model (Lakebase)

**`docai.requests`** - Tracks each extraction request through its lifecycle.

| Column | Type | Description |
|---|---|---|
| `request_id` | UUID PK | Unique identifier |
| `source_system` | VARCHAR | Calling system identifier |
| `doc_type` | VARCHAR | Document type hint |
| `mode` | VARCHAR | `sync` or `async` |
| `status` | VARCHAR | `CREATED`, `PROCESSING`, `COMPLETED`, `FAILED` |
| `volume_path` | VARCHAR | UC Volume path for uploaded files |
| `gcs_input_path` | VARCHAR | GCS input URI (async) |
| `gcs_output_path` | VARCHAR | GCS output URI (async) |
| `operation_id` | VARCHAR | Doc AI LRO operation name (async) |
| `file_count` | INTEGER | Number of files submitted |
| `error_detail` | TEXT | Error message on failure |
| `retry_count` | INTEGER | Poll retry counter |
| `created_at` | TIMESTAMPTZ | Request creation time |
| `updated_at` | TIMESTAMPTZ | Last status update time |

**`docai.results`** - Stores extracted output per file.

| Column | Type | Description |
|---|---|---|
| `id` | SERIAL PK | Auto-increment ID |
| `request_id` | UUID FK | Parent request |
| `file_name` | VARCHAR | Original file name |
| `extracted_json` | JSONB | Full Doc AI output (pages, entities, text) |
| `page_count` | INTEGER | Number of pages extracted |
| `created_at` | TIMESTAMPTZ | Result storage time |

### GCS JSON Normalization

Doc AI batch output uses camelCase keys (`boundingPoly`, `normalizedVertices`, `textAnchor`), while the sync API returns proto-plus objects. The `normalize_raw_document_json()` function in `docai_client.py` normalizes both formats to a consistent structure:

```json
{
  "text": "full document text...",
  "pages": [{
    "page_number": 1,
    "width": 2550, "height": 3300,
    "blocks": [{"bbox": [{"x": 0.1, "y": 0.2}, ...], "text": "...", "confidence": 0.99}],
    "paragraphs": [...],
    "lines": [...],
    "tokens": [...],
    "form_fields": [{"field": {...}, "value": {...}}]
  }],
  "entities": [{"type": "...", "mention_text": "...", "confidence": 0.95}]
}
```

---

## Deployment

### Prerequisites

- Databricks workspace with Apps enabled
- GCP project with Document AI API enabled and a processor created
- GCS bucket for async file staging
- GCP service account with:
  - `roles/documentai.editor` on the project
  - `roles/storage.objectAdmin` on the GCS bucket
- Lakebase instance with a database and user created
- Databricks CLI configured with a workspace profile

### 1. Store Secrets

```bash
# Create secret scope
databricks secrets create-scope doc-ai

# Store GCP service account key (JSON file)
databricks secrets put-secret doc-ai gcp-sa-key-json --string-value "$(cat /path/to/sa-key.json)"

# Store Lakebase password
databricks secrets put-secret doc-ai lakebase-password --string-value "<password>"
```

### 2. Run Database Migration

Run the migration script with a privileged Lakebase user (the app user only has DML permissions):

```bash
psql "host=<lakebase-host> dbname=doc-ai user=<admin-user> sslmode=require" \
  -f migrations/001_init.sql
```

This creates the `docai` schema, `requests` and `results` tables, indexes, and grants permissions to the app user.

### 3. Deploy Backend App (via DABs)

Update `databricks.yml` and `api/app.yaml` with your environment-specific values:
- GCP project ID, processor ID, processor version
- GCS bucket name
- Lakebase host, database, user
- UC Volume path

```bash
# Deploy the bundle (uploads code + configures resources)
databricks bundle deploy

# Trigger app deployment (bundle deploy uploads code but may not restart the app)
databricks apps deploy doc-ai-extractor \
  --source-code-path /Workspace/Users/<you>/.bundle/doc-ai-extractor/default/files/api
```

The DABs bundle configures three resources on the app:
- `gcp-sa-key` - Secret for GCP service account key
- `lakebase-pwd` - Secret for Lakebase password
- `staging-volume` - UC Volume with WRITE permission

### 4. Deploy Test UI App

The tester app is managed outside DABs because it requires an `app` resource type (for app-to-app auth) which DABs doesn't support yet.

```bash
# Create the app (first time only)
databricks apps create doc-ai-tester

# Upload code
databricks workspace import /Workspace/Users/<you>/apps/doc-ai-tester/app.py \
  --file app/app.py --format AUTO --overwrite
databricks workspace import /Workspace/Users/<you>/apps/doc-ai-tester/app.yaml \
  --file app/app.yaml --format AUTO --overwrite
databricks workspace import /Workspace/Users/<you>/apps/doc-ai-tester/requirements.txt \
  --file app/requirements.txt --format AUTO --overwrite
databricks workspace import /Workspace/Users/<you>/apps/doc-ai-tester/static/index.html \
  --file app/static/index.html --format AUTO --overwrite

# Deploy
databricks apps deploy doc-ai-tester \
  --source-code-path /Workspace/Users/<you>/apps/doc-ai-tester
```

**Add backend-api resource** (app-to-app binding, via REST API):

```bash
databricks api patch /api/2.0/preview/apps/doc-ai-tester \
  --json '{
    "resources": [{
      "name": "backend-api",
      "app": {
        "name": "doc-ai-extractor",
        "permission": "CAN_USE"
      }
    }]
  }'
```

This allows the tester's service principal to call the backend API with authentication.

---

## Test UI App (`app/`)

A single-page web application for exercising the extraction workflow end-to-end.

### How It Works

The test UI is a Databricks App that proxies all API calls through its own service principal:

```
Browser  -->  Tester App (/api/*)  -->  Backend App (SP auth)
         -->  Tester App (/upload)  -->  UC Volume (SP auth)
```

- **No PAT or user tokens** - the app's service principal handles all authentication
- **Backend proxy** - all `/api/*` requests are forwarded to the backend with SP credentials via `httpx`
- **File upload** - files are uploaded to the UC Volume via the Databricks SDK (`w.files.upload`)
- **Volume file serving** - original documents are fetched from the volume via the backend's `/requests/{id}/file/{name}` endpoint for rendering in the viewer

### UI Features

**Sync Panel** - Single-document extraction workflow:
1. Start a request (gets request ID + volume path)
2. Upload a file to the volume
3. Trigger sync extraction
4. View results in the document viewer

**Async Panel** - Multi-document batch extraction:
1. Start a request
2. Upload multiple files
3. Trigger async extraction (files go to GCS, Doc AI batch starts)
4. Poll for status (manual or auto-poll every 10s)
5. View results in the document viewer

**Request Lookup** - Open any request by ID:
- Shows status, duration, GCS paths, operation details
- Opens completed results in the document viewer
- Supports reprocessing of failed/completed requests

**Request History** - Table of recent requests (last 24h):
- Filter by status (CREATED, PROCESSING, COMPLETED, FAILED)
- Quick-open and reprocess buttons per row

**Document Viewer** - Full-width interactive viewer:
- Renders the **original document** from the UC Volume with bounding box overlays
- Layer toggles for blocks, paragraphs, lines, tokens, form fields
- **Click any bounding box** to see the extracted text in a tooltip adjacent to the clicked region
- Multi-document tabs for batch results
- Page navigation for multi-page documents
- For non-image files (PDFs), falls back to rendering extracted text in bounding box positions on a white canvas
