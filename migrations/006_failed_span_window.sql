CREATE INDEX spans_failed_end_time_idx ON spans (end_time_ns) WHERE status = 'ERROR';
