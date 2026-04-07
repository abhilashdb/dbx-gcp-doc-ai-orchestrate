from datetime import datetime
from typing import Any, Optional

from pydantic import BaseModel, Field


# --- Request bodies ---


class StartRequest(BaseModel):
    source_system: str = Field(..., description="Identifier of the calling system")
    doc_type: Optional[str] = Field(None, description="Optional document type hint")


class SyncExtractRequest(BaseModel):
    request_id: str = Field(..., description="UUID from /requests/start")
    file_name: str = Field(..., description="File name within the request's volume folder")


class AsyncExtractRequest(BaseModel):
    request_id: str = Field(..., description="UUID from /requests/start")


# --- Response bodies ---


class StartResponse(BaseModel):
    request_id: str
    upload_volume_path: str


class SyncExtractResponse(BaseModel):
    request_id: str
    status: str
    document: dict[str, Any]


class AsyncExtractResponse(BaseModel):
    request_id: str
    status: str
    operation_id: Optional[str] = None
    gcs_input_path: Optional[str] = None


class StatusResponse(BaseModel):
    request_id: str
    status: str
    created_at: datetime
    updated_at: datetime
    mode: Optional[str] = None
    volume_path: Optional[str] = None
    operation_id: Optional[str] = None
    operation_console_url: Optional[str] = None
    gcs_input_path: Optional[str] = None
    gcs_output_path: Optional[str] = None
    error_detail: Optional[str] = None
    file_count: Optional[int] = None
    retry_count: Optional[int] = None
    duration_seconds: Optional[float] = None


class FileResult(BaseModel):
    file_name: str
    extracted_json: dict[str, Any]
    page_count: Optional[int] = None


class ResultResponse(BaseModel):
    request_id: str
    status: str
    results: list[FileResult]


class ErrorResponse(BaseModel):
    detail: str
