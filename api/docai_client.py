import json
import logging
import mimetypes
import os
import tempfile
from typing import Any, Optional

from google.api_core.client_options import ClientOptions
from google.cloud import documentai_v1 as documentai
from google.oauth2 import service_account

from config import Config

logger = logging.getLogger(__name__)


def _get_credentials(config: Config):
    """Build credentials from service account key JSON (base64-encoded in env var or file path)."""
    sa_key = config.gcp_sa_key_json

    # If it looks like a file path, load from file
    if sa_key.startswith("/") or sa_key.startswith("{"):
        if sa_key.startswith("{"):
            info = json.loads(sa_key)
        else:
            with open(sa_key) as f:
                info = json.load(f)
    else:
        # Assume base64-encoded
        import base64
        info = json.loads(base64.b64decode(sa_key))

    return service_account.Credentials.from_service_account_info(info)


class DocAIClient:
    def __init__(self, config: Config):
        self._config = config
        opts = ClientOptions(
            api_endpoint=f"{config.gcp_location}-documentai.googleapis.com"
        )
        credentials = _get_credentials(config)
        self._client = documentai.DocumentProcessorServiceClient(
            client_options=opts, credentials=credentials
        )

    def process_sync(self, file_bytes: bytes, file_name: str) -> dict[str, Any]:
        """Synchronous single-document extraction via inline blob."""
        mime_type = mimetypes.guess_type(file_name)[0] or "application/pdf"

        request = documentai.ProcessRequest(
            name=self._config.processor_name,
            raw_document=documentai.RawDocument(
                content=file_bytes, mime_type=mime_type
            ),
        )

        result = self._client.process_document(request=request)
        doc = result.document

        return {
            "text": doc.text,
            "pages": [_page_to_dict(p, doc.text) for p in doc.pages],
            "entities": [_entity_to_dict(e) for e in doc.entities],
            "mime_type": mime_type,
        }

    def batch_process_async(
        self, gcs_uris: list[str], gcs_output_prefix: str
    ) -> str:
        """Start async batch processing with explicit file URIs and mime types.

        Args:
            gcs_uris: List of gs:// URIs to process
            gcs_output_prefix: GCS URI prefix for output
        Returns:
            Operation name (operation_id)
        """
        gcs_documents = []
        for uri in gcs_uris:
            mime = mimetypes.guess_type(uri)[0] or "application/pdf"
            gcs_documents.append(
                documentai.GcsDocument(gcs_uri=uri, mime_type=mime)
            )

        input_config = documentai.BatchDocumentsInputConfig(
            gcs_documents=documentai.GcsDocuments(documents=gcs_documents)
        )
        output_config = documentai.DocumentOutputConfig(
            gcs_output_config=documentai.DocumentOutputConfig.GcsOutputConfig(
                gcs_uri=gcs_output_prefix
            )
        )

        request = documentai.BatchProcessRequest(
            name=self._config.processor_name,
            input_documents=input_config,
            document_output_config=output_config,
        )

        logger.info(
            "Batch process request: processor=%s, files=%s, output=%s",
            self._config.processor_name, gcs_uris, gcs_output_prefix,
        )
        operation = self._client.batch_process_documents(request=request)
        logger.info("Batch process started: %s", operation.operation.name)
        return operation.operation.name

    def check_operation(self, operation_name: str) -> dict[str, Any]:
        """Poll an LRO and return its status."""
        op = self._client.transport.operations_client.get_operation(operation_name)

        if op.done:
            metadata = documentai.BatchProcessMetadata.deserialize(
                op.metadata.value
            )
            statuses = []
            for s in metadata.individual_process_statuses:
                statuses.append(
                    {
                        "input_gcs_source": s.input_gcs_source,
                        "output_gcs_destination": s.output_gcs_destination,
                        "status_code": s.status.code,
                        "status_message": s.status.message,
                    }
                )

            if op.error.code != 0:
                # Include per-file statuses in the error for debugging
                error_detail = op.error.message
                failed = [s for s in statuses if s["status_code"] != 0]
                if failed:
                    file_errors = "; ".join(
                        f"{s['input_gcs_source']}: {s['status_message']}"
                        for s in failed
                    )
                    error_detail = f"{error_detail} | File errors: {file_errors}"
                logger.error("Batch process error: %s", error_detail)
                return {
                    "done": True,
                    "success": False,
                    "error": error_detail,
                    "statuses": statuses,
                }

            return {"done": True, "success": True, "statuses": statuses}

        return {"done": False}


def _bbox_from_layout(layout, doc_text: str) -> dict[str, Any]:
    """Extract bounding box and text from a layout element."""
    result = {}
    if layout.bounding_poly and layout.bounding_poly.normalized_vertices:
        verts = layout.bounding_poly.normalized_vertices
        result["bbox"] = [{"x": v.x, "y": v.y} for v in verts]
    if layout.text_anchor and layout.text_anchor.text_segments:
        text_parts = []
        for seg in layout.text_anchor.text_segments:
            start = int(seg.start_index) if seg.start_index else 0
            end = int(seg.end_index) if seg.end_index else 0
            text_parts.append(doc_text[start:end])
        result["text"] = "".join(text_parts).strip()
    if layout.confidence:
        result["confidence"] = layout.confidence
    return result


def _page_to_dict(page, doc_text: str) -> dict[str, Any]:
    return {
        "page_number": page.page_number,
        "width": page.dimension.width if page.dimension else None,
        "height": page.dimension.height if page.dimension else None,
        "blocks": [_bbox_from_layout(b.layout, doc_text) for b in page.blocks],
        "paragraphs": [_bbox_from_layout(p.layout, doc_text) for p in page.paragraphs],
        "lines": [_bbox_from_layout(l.layout, doc_text) for l in page.lines],
        "tokens": [_bbox_from_layout(t.layout, doc_text) for t in page.tokens],
        "tables": len(page.tables),
        "form_fields": [
            {
                "field": _bbox_from_layout(ff.field_name, doc_text),
                "value": _bbox_from_layout(ff.field_value, doc_text),
            }
            for ff in page.form_fields
        ],
    }


def _entity_to_dict(entity) -> dict[str, Any]:
    return {
        "type": entity.type_,
        "mention_text": entity.mention_text,
        "confidence": entity.confidence,
    }


def _get(d: dict, *keys):
    """Get value from dict trying multiple key variants (camelCase + snake_case)."""
    for k in keys:
        if k in d:
            return d[k]
    return None


def normalize_raw_document_json(raw: dict) -> dict:
    """Transform raw Doc AI JSON (from GCS batch output) to our viewer format.

    Handles both camelCase (GCS output) and snake_case (proto-plus) key formats.
    If data already has our format (elements have 'bbox' key), passes through.
    """
    doc_text = raw.get("text", "")
    pages = []
    for page in raw.get("pages", []):
        # Check if already normalized (our format has bbox directly on elements)
        sample_para = (page.get("paragraphs") or [None])[0]
        if sample_para and "bbox" in sample_para:
            pages.append(page)  # Already in our format
            continue

        dim = _get(page, "dimension", {}) or {}
        ff_key = _get(page, "formFields", "form_fields") or []
        # Handle form fields key
        form_fields_raw = page.get("formFields", page.get("form_fields", []))

        pages.append({
            "page_number": _get(page, "pageNumber", "page_number") or 0,
            "width": dim.get("width"),
            "height": dim.get("height"),
            "blocks": [_normalize_element(e, doc_text) for e in page.get("blocks", [])],
            "paragraphs": [_normalize_element(e, doc_text) for e in page.get("paragraphs", [])],
            "lines": [_normalize_element(e, doc_text) for e in page.get("lines", [])],
            "tokens": [_normalize_element(e, doc_text) for e in page.get("tokens", [])],
            "tables": len(page.get("tables", [])),
            "form_fields": [
                {
                    "field": _normalize_element(
                        ff.get("fieldName", ff.get("field_name", {})), doc_text
                    ),
                    "value": _normalize_element(
                        ff.get("fieldValue", ff.get("field_value", {})), doc_text
                    ),
                }
                for ff in form_fields_raw
            ],
        })

    return {
        "text": doc_text,
        "pages": pages,
        "entities": [
            {
                "type": e.get("type", e.get("type_", "")),
                "mention_text": e.get("mentionText", e.get("mention_text", "")),
                "confidence": e.get("confidence", 0),
            }
            for e in raw.get("entities", [])
        ],
    }


def _normalize_element(elem: dict, doc_text: str) -> dict:
    """Normalize a single element from raw JSON. Handles camelCase + snake_case."""
    if not elem:
        return {}
    result = {}

    # Get the layout — could be nested under "layout" or be the element itself
    layout = elem.get("layout", elem)

    # Extract bounding box — try both camelCase and snake_case
    bp = (
        layout.get("boundingPoly")
        or layout.get("bounding_poly")
        or {}
    )
    verts = (
        bp.get("normalizedVertices")
        or bp.get("normalized_vertices")
        or []
    )
    if verts:
        result["bbox"] = [{"x": v.get("x", 0), "y": v.get("y", 0)} for v in verts]

    # Extract text
    ta = (
        layout.get("textAnchor")
        or layout.get("text_anchor")
        or {}
    )
    segments = (
        ta.get("textSegments")
        or ta.get("text_segments")
        or []
    )
    if segments and doc_text:
        text_parts = []
        for seg in segments:
            start = int(seg.get("startIndex", seg.get("start_index", 0)) or 0)
            end = int(seg.get("endIndex", seg.get("end_index", 0)) or 0)
            text_parts.append(doc_text[start:end])
        result["text"] = "".join(text_parts).strip()

    conf = layout.get("confidence")
    if conf is not None:
        result["confidence"] = conf

    return result
