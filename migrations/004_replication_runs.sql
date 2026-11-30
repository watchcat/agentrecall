CREATE TABLE IF NOT EXISTS replication_runs (
    run_seq BIGINT PRIMARY KEY,
    started_at VARCHAR NOT NULL,
    finished_at VARCHAR NOT NULL,
    peer_replica_id VARCHAR NOT NULL,
    role VARCHAR NOT NULL,
    outcome VARCHAR NOT NULL,
    sent_count BIGINT NOT NULL,
    received_count BIGINT NOT NULL,
    conflict_count BIGINT NOT NULL,
    error_kind VARCHAR,
    repeat_count BIGINT NOT NULL
);
