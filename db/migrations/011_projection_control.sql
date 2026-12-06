-- Durable business maintenance gate and installation/replay audit only.
CREATE TABLE IF NOT EXISTS sync_business_write_gate (
    gate_id TINYINT PRIMARY KEY,
    state VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    revision BIGINT NOT NULL,
    freeze_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NULL,
    reason VARCHAR(500) NOT NULL,
    frozen_at DATETIME(6) NULL,
    updated_at DATETIME(6) NOT NULL,
    CHECK (gate_id=1),
    CHECK (state IN ('OPEN','FROZEN')),
    CHECK (revision>=0),
    CHECK ((state='OPEN' AND freeze_id IS NULL AND frozen_at IS NULL) OR
           (state='FROZEN' AND freeze_id IS NOT NULL AND frozen_at IS NOT NULL))
) ENGINE=InnoDB;
INSERT IGNORE INTO sync_business_write_gate(gate_id,state,revision,reason,updated_at)
VALUES(1,'OPEN',0,'',UTC_TIMESTAMP(6));
CREATE TABLE IF NOT EXISTS sync_projection_control_log (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    operation VARCHAR(32) NOT NULL,
    reference_id VARCHAR(32) NULL,
    details JSON NOT NULL,
    occurred_at DATETIME(6) NOT NULL
) ENGINE=InnoDB;
