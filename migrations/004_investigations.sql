CREATE TABLE investigations (
    id UUID PRIMARY KEY,
    trace_id VARCHAR(32) NOT NULL,
    status TEXT NOT NULL,
    summary TEXT,
    report JSONB,
    evidence JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX investigations_trace_created_idx ON investigations(trace_id, created_at DESC);
