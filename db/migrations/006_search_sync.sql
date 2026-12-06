-- Current worker liveness; no JetStream schema is installed.
CREATE TABLE IF NOT EXISTS sync_worker_state (
    component VARCHAR(64) NOT NULL PRIMARY KEY,
    state VARCHAR(32) NOT NULL,
    heartbeat_at DATETIME(6) NOT NULL,
    last_event_at DATETIME(6) NULL,
    last_error VARCHAR(1024) NULL
) ENGINE=InnoDB;
