CREATE TABLE traces (
    trace_id VARCHAR(32) PRIMARY KEY,
    root_service TEXT,
    root_operation TEXT,
    start_time TIMESTAMPTZ,
    end_time TIMESTAMPTZ,
    start_time_ns BIGINT NOT NULL,
    end_time_ns BIGINT NOT NULL,
    duration_ms DOUBLE PRECISION,
    span_count INTEGER NOT NULL DEFAULT 0,
    error_count INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE spans (
    trace_id VARCHAR(32) NOT NULL,
    span_id VARCHAR(16) NOT NULL,
    parent_span_id VARCHAR(16),
    service_name TEXT NOT NULL,
    operation TEXT NOT NULL,
    start_time_ns BIGINT NOT NULL,
    end_time_ns BIGINT NOT NULL,
    status TEXT NOT NULL,
    attributes JSONB NOT NULL DEFAULT '{}',
    resource_attributes JSONB NOT NULL DEFAULT '{}',
    envelope JSONB NOT NULL,
    source_partition INTEGER NOT NULL,
    source_offset BIGINT NOT NULL,
    PRIMARY KEY (trace_id, span_id)
);

CREATE INDEX spans_service_name_idx ON spans (service_name);
CREATE INDEX spans_start_time_ns_idx ON spans (start_time_ns);
CREATE INDEX spans_status_idx ON spans (status);

CREATE TABLE incidents (
    id UUID PRIMARY KEY,
    trace_id VARCHAR(32) NOT NULL,
    status TEXT NOT NULL,
    summary TEXT,
    report JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE parquet_files (
    id UUID PRIMARY KEY,
    signal_type TEXT NOT NULL,
    service_name TEXT NOT NULL,
    partition_date DATE NOT NULL,
    file_path TEXT NOT NULL UNIQUE,
    record_count BIGINT NOT NULL,
    min_timestamp_ns BIGINT,
    max_timestamp_ns BIGINT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
