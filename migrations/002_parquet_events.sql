CREATE TABLE parquet_events (
    event_id TEXT PRIMARY KEY
);

CREATE INDEX parquet_files_signal_time_idx
    ON parquet_files (signal_type, min_timestamp_ns, max_timestamp_ns);

CREATE INDEX parquet_files_service_time_idx
    ON parquet_files (service_name, min_timestamp_ns, max_timestamp_ns);
