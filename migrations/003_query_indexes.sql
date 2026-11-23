CREATE INDEX traces_start_id_idx ON traces (start_time_ns DESC, trace_id DESC);

CREATE INDEX spans_service_start_trace_idx ON spans (service_name, start_time_ns, trace_id);
