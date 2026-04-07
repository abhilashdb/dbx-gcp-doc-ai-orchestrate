import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Any, Optional

import psycopg2
import psycopg2.extras
from psycopg2.pool import ThreadedConnectionPool

from config import Config

logger = logging.getLogger(__name__)

psycopg2.extras.register_uuid()

SCHEMA_SQL = """
CREATE SCHEMA IF NOT EXISTS docai;
SET search_path TO docai;

CREATE TABLE IF NOT EXISTS requests (
    request_id   UUID PRIMARY KEY,
    source_system VARCHAR(255) NOT NULL,
    doc_type     VARCHAR(255),
    mode         VARCHAR(10),
    status       VARCHAR(20) NOT NULL DEFAULT 'CREATED',
    volume_path  VARCHAR(1024),
    gcs_input_path  VARCHAR(1024),
    gcs_output_path VARCHAR(1024),
    operation_id VARCHAR(512),
    file_count   INTEGER DEFAULT 0,
    error_detail TEXT,
    retry_count  INTEGER DEFAULT 0,
    created_at   TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS results (
    id           SERIAL PRIMARY KEY,
    request_id   UUID NOT NULL REFERENCES requests(request_id),
    file_name    VARCHAR(1024) NOT NULL,
    extracted_json JSONB,
    page_count   INTEGER,
    created_at   TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_requests_status_mode ON requests(status, mode);
CREATE INDEX IF NOT EXISTS idx_results_request_id ON results(request_id);
"""


class Database:
    def __init__(self, config: Config):
        self._pool = ThreadedConnectionPool(
            minconn=2,
            maxconn=10,
            host=config.lakebase_host,
            port=config.lakebase_port,
            dbname=config.lakebase_database,
            user=config.lakebase_user,
            password=config.lakebase_password,
            sslmode="require",
            options="-c search_path=docai,public",
        )

    def verify_schema(self):
        """Verify that required tables exist. Fails fast if migrations haven't been run."""
        conn = self._pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT to_regclass('docai.requests'), to_regclass('docai.results')"
                )
                requests_tbl, results_tbl = cur.fetchone()
                if not requests_tbl or not results_tbl:
                    missing = []
                    if not requests_tbl:
                        missing.append("docai.requests")
                    if not results_tbl:
                        missing.append("docai.results")
                    raise RuntimeError(
                        f"Missing tables: {', '.join(missing)}. "
                        "Run the migration script (migrations/001_init.sql) first."
                    )
            logger.info("Database schema verified")
        finally:
            self._pool.putconn(conn)

    def close(self):
        self._pool.closeall()

    # ---- requests table ----

    def create_request(
        self, source_system: str, doc_type: Optional[str], volume_path: str
    ) -> str:
        request_id = str(uuid.uuid4())
        conn = self._pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """INSERT INTO requests (request_id, source_system, doc_type, volume_path)
                       VALUES (%s, %s, %s, %s)""",
                    (request_id, source_system, doc_type, volume_path),
                )
            conn.commit()
            return request_id
        finally:
            self._pool.putconn(conn)

    def get_request(self, request_id: str) -> Optional[dict[str, Any]]:
        conn = self._pool.getconn()
        try:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    "SELECT * FROM requests WHERE request_id = %s", (request_id,)
                )
                row = cur.fetchone()
                return dict(row) if row else None
        finally:
            self._pool.putconn(conn)

    def update_request(self, request_id: str, **fields) -> None:
        if not fields:
            return
        fields["updated_at"] = datetime.now(timezone.utc)
        set_clause = ", ".join(f"{k} = %s" for k in fields)
        values = list(fields.values()) + [request_id]
        conn = self._pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"UPDATE requests SET {set_clause} WHERE request_id = %s", values
                )
            conn.commit()
        finally:
            self._pool.putconn(conn)

    def get_processing_async_requests(self) -> list[dict[str, Any]]:
        conn = self._pool.getconn()
        try:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """SELECT * FROM requests
                       WHERE status = 'PROCESSING' AND mode = 'async'
                       ORDER BY created_at"""
                )
                return [dict(r) for r in cur.fetchall()]
        finally:
            self._pool.putconn(conn)

    def claim_processing_async_requests(self) -> list[dict[str, Any]]:
        """Claim rows with FOR UPDATE SKIP LOCKED for safe multi-instance polling."""
        conn = self._pool.getconn()
        try:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """SELECT * FROM requests
                       WHERE status = 'PROCESSING' AND mode = 'async'
                       ORDER BY created_at
                       FOR UPDATE SKIP LOCKED"""
                )
                rows = [dict(r) for r in cur.fetchall()]
            conn.commit()
            return rows
        finally:
            self._pool.putconn(conn)

    def list_requests(
        self, status: Optional[str] = None, since_hours: int = 24
    ) -> list[dict[str, Any]]:
        conn = self._pool.getconn()
        try:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                query = "SELECT request_id, source_system, doc_type, mode, status, file_count, error_detail, created_at, updated_at FROM requests WHERE created_at >= NOW() - INTERVAL '%s hours'"
                params: list = [since_hours]
                if status:
                    query += " AND status = %s"
                    params.append(status)
                query += " ORDER BY created_at DESC"
                cur.execute(query, params)
                return [dict(r) for r in cur.fetchall()]
        finally:
            self._pool.putconn(conn)

    def count_inflight_async(self) -> int:
        conn = self._pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) FROM requests WHERE status = 'PROCESSING' AND mode = 'async'"
                )
                return cur.fetchone()[0]
        finally:
            self._pool.putconn(conn)

    # ---- results table ----

    def delete_results(self, request_id: str) -> None:
        conn = self._pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM results WHERE request_id = %s", (request_id,))
            conn.commit()
        finally:
            self._pool.putconn(conn)

    def insert_result(
        self,
        request_id: str,
        file_name: str,
        extracted_json: dict,
        page_count: Optional[int] = None,
    ) -> None:
        conn = self._pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """INSERT INTO results (request_id, file_name, extracted_json, page_count)
                       VALUES (%s, %s, %s, %s)""",
                    (request_id, file_name, json.dumps(extracted_json), page_count),
                )
            conn.commit()
        finally:
            self._pool.putconn(conn)

    def get_results(self, request_id: str) -> list[dict[str, Any]]:
        conn = self._pool.getconn()
        try:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    "SELECT file_name, extracted_json, page_count FROM results WHERE request_id = %s ORDER BY id",
                    (request_id,),
                )
                return [dict(r) for r in cur.fetchall()]
        finally:
            self._pool.putconn(conn)
