package syncpipe

import (
	"context"
	"database/sql"
	"fmt"
	"ticketpulse/internal/projection"
)

// A recreated Kafka topic invalidates offsets. Never silently resume a CDC
// checkpoint against a fresh empty log of the same name.
func (s *StateStore) VerifyQueue(ctx context.Context, q *Queue) error {
	if err := projection.RejectRetiredState(ctx, s.DB); err != nil {
		return err
	}
	return s.verifyQueue(ctx, q, true)
}

// VerifyExistingQueue is read-only: an executor cannot initialize a lost pipeline.
func (s *StateStore) VerifyExistingQueue(ctx context.Context, q *Queue) error {
	return s.verifyQueue(ctx, q, false)
}

func (s *StateStore) verifyQueue(ctx context.Context, q *Queue, register bool) error {
	topics, err := q.Admin.ListTopics(ctx, q.Topic)
	if err != nil {
		return err
	}
	detail, ok := topics[q.Topic]
	if !ok || detail.Err != nil || len(detail.Partitions) != int(q.Partitions) {
		return fmt.Errorf("Kafka topic metadata unavailable")
	}
	id := detail.ID.String()
	var topic, storedID string
	var partitions int32
	err = s.DB.QueryRowContext(ctx, "SELECT topic,topic_id,partition_count FROM sync_kafka_pipeline WHERE pipeline_name='tickets-v1'").Scan(&topic, &storedID, &partitions)
	if err == sql.ErrNoRows {
		if !register {
			return fmt.Errorf("saved Kafka pipeline missing; executor startup refused")
		}
		_, err = s.DB.ExecContext(ctx, "INSERT IGNORE INTO sync_kafka_pipeline(pipeline_name,topic,topic_id,partition_count,created_at) VALUES('tickets-v1',?,?,?,UTC_TIMESTAMP(6))", q.Topic, id, q.Partitions)
		if err != nil {
			return err
		}
		err = s.DB.QueryRowContext(ctx, "SELECT topic,topic_id,partition_count FROM sync_kafka_pipeline WHERE pipeline_name='tickets-v1'").Scan(&topic, &storedID, &partitions)
	}
	if err != nil {
		return err
	}
	if topic != q.Topic || storedID != id || partitions != q.Partitions {
		return fmt.Errorf("Kafka topic identity/config differs from saved pipeline; explicit migration or re-bootstrap required")
	}
	return nil
}
