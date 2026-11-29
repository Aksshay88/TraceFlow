ALTER TABLE parquet_files ADD COLUMN trace_ids TEXT[];
CREATE INDEX parquet_files_trace_ids_idx ON parquet_files USING gin (trace_ids);
