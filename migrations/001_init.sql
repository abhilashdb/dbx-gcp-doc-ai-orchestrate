-- Migration 001: Initial schema for Doc AI Extraction Service
-- Run against Lakebase with a privileged user (e.g. admin)
--
-- Usage:
--   psql "host=<lakebase-host> dbname=<database> user=<admin_user> sslmode=require" \
--         -f 001_init.sql

CREATE SCHEMA IF NOT EXISTS docai;

CREATE TABLE IF NOT EXISTS docai.requests (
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

CREATE TABLE IF NOT EXISTS docai.results (
    id           SERIAL PRIMARY KEY,
    request_id   UUID NOT NULL REFERENCES docai.requests(request_id),
    file_name    VARCHAR(1024) NOT NULL,
    extracted_json JSONB,
    page_count   INTEGER,
    created_at   TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_requests_status_mode ON docai.requests(status, mode);
CREATE INDEX IF NOT EXISTS idx_results_request_id ON docai.results(request_id);

-- Grant permissions to the app user
-- Grant permissions to your app user
GRANT USAGE ON SCHEMA docai TO "<your-lakebase-user>";
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA docai TO "<your-lakebase-user>";
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA docai TO "<your-lakebase-user>";
