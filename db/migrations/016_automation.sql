-- M6. Install 011 first. Installer adds History columns only when absent.
CREATE TABLE IF NOT EXISTS auto_catalog (
 organization_id BIGINT NOT NULL PRIMARY KEY,
 dataset_id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 revision BIGINT NOT NULL DEFAULT 0,
 enabled BOOLEAN NOT NULL DEFAULT FALSE,
 disabled_through BIGINT NOT NULL DEFAULT 0,
 legacy_through BIGINT NOT NULL DEFAULT 0,
 generations JSON NOT NULL,
 updated_at DATETIME(6) NOT NULL,
 CHECK (revision>=0 AND disabled_through>=0)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS auto_rule_sets (
 organization_id BIGINT NOT NULL,
 revision BIGINT NOT NULL,
 config JSON NOT NULL,
 config_sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 created_at DATETIME(6) NOT NULL,
 PRIMARY KEY(organization_id,revision),
 FOREIGN KEY (organization_id) REFERENCES auto_catalog(organization_id)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS auto_event_receipts (
 organization_id BIGINT NOT NULL,
 ticket_id BIGINT NOT NULL,
 input_version BIGINT NOT NULL,
 input_sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 result JSON NOT NULL,
 created_at DATETIME(6) NOT NULL,
 PRIMARY KEY(organization_id,ticket_id,input_version),
 KEY idx_auto_receipt_time(organization_id,created_at),
 FOREIGN KEY (organization_id,ticket_id) REFERENCES tickets(organization_id,id)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS auto_isolations (
 topic_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 partition_id INT NOT NULL,
 record_offset BIGINT NOT NULL,
 reason VARCHAR(64) NOT NULL,
 payload MEDIUMBLOB NOT NULL,
 created_at DATETIME(6) NOT NULL,
 PRIMARY KEY(topic_id,partition_id,record_offset),
 CHECK (partition_id>=0 AND record_offset>=0)
) ENGINE=InnoDB;
