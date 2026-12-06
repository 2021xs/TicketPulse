-- Source barrier issuance shared by CDC and independent recovery.
CREATE TABLE IF NOT EXISTS sync_source_watermark (
    source_name VARCHAR(64) NOT NULL PRIMARY KEY,
    barrier_id VARCHAR(64) NOT NULL,
    issued_at DATETIME(6) NOT NULL
) ENGINE=InnoDB;
