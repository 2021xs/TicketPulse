-- Explicit M6 product migration, requires installed 016. No ticket or History writes.
CREATE TABLE IF NOT EXISTS notifications (
 id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
 organization_id BIGINT NOT NULL,
 recipient_id BIGINT NOT NULL,
 ticket_id BIGINT NOT NULL,
 title VARCHAR(200) NOT NULL,
 body TEXT NOT NULL,
 rule_id BIGINT NOT NULL,
 rule_set_revision BIGINT NOT NULL,
 input_version BIGINT NOT NULL,
 execution_id CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 input_causality JSON NOT NULL,
 created_at DATETIME(6) NOT NULL,
 read_at DATETIME(6) NULL,
 UNIQUE KEY uk_notification_execution(organization_id,execution_id),
 KEY idx_notification_inbox(organization_id,recipient_id,id),
 KEY idx_notification_unread(organization_id,recipient_id,read_at,id),
 FOREIGN KEY(organization_id,recipient_id) REFERENCES users(organization_id,id),
 FOREIGN KEY(organization_id,ticket_id) REFERENCES tickets(organization_id,id),
 FOREIGN KEY(organization_id,rule_set_revision) REFERENCES auto_rule_sets(organization_id,revision)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
