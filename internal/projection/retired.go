package projection

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

var ErrRetiredState = errors.New("RETIRED_PROJECTION_STATE")

// RejectRetiredState does not recover or interpret the old protocol. It refuses
// initialized retired control state so the new binaries cannot bypass a freeze,
// take over an old target, or silently replace a JetStream-only checkpoint.
// Empty compatibility tables on an otherwise Kafka-only source are tolerated.
func RejectRetiredState(ctx context.Context, q rowQuery) error {
	const retired = "'sync_projection_versions','sync_projection_progress_bindings','sync_projection_handoffs','sync_projection_handoff_partitions','sync_projection_target_owners','sync_projection_handoff_log','sync_projection_deliveries','sync_projection_worker_state','sync_projection_watermarks','sync_projection_read_selection','sync_projection_read_switches','sync_projection_read_execution','sync_projection_api_boots','sync_projection_legacy_boots','sync_projection_control_log','sync_cdc_checkpoint','sync_deliveries','sync_ck_deliveries','sync_consumer_watermarks','sync_analytics_bootstrap','sync_kafka_cdc_checkpoint'"
	var data []byte
	if err := q.QueryRowContext(ctx, "SELECT COALESCE(JSON_ARRAYAGG(table_name),JSON_ARRAY()) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name IN ("+retired+")").Scan(&data); err != nil {
		return fmt.Errorf("%w: metadata inspection failed: %v", ErrRetiredState, err)
	}
	var names []string
	if err := json.Unmarshal(data, &names); err != nil {
		return fmt.Errorf("%w: metadata list invalid: %v", ErrRetiredState, err)
	}
	present := map[string]bool{}
	for _, name := range names {
		if name == "" || present[name] {
			return fmt.Errorf("%w: metadata list incomplete", ErrRetiredState)
		}
		present[name] = true
	}
	count := func(table string) (int64, error) {
		var n int64
		err := q.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM "+table+" LIMIT 1)").Scan(&n)
		return n, err
	}
	for name := range present {
		if !strings.HasPrefix(name, "sync_projection_") || name == "sync_projection_control_log" {
			continue
		}
		n, err := count(name)
		if err != nil {
			return fmt.Errorf("%w: retired metadata unreadable: %v", ErrRetiredState, err)
		}
		if n != 0 {
			return fmt.Errorf("%w: initialized %s; use the frozen release and review the retirement procedure", ErrRetiredState, name)
		}
	}
	if present["sync_projection_control_log"] {
		var n int64
		err := q.QueryRowContext(ctx, "SELECT COUNT(*) FROM sync_projection_control_log WHERE operation IN ('register_ACTIVE','register_PREPARED','install_handoff','install_handoff_schema','install_read_control','install_read_runtime','install_read_rollback','enable_read_control')").Scan(&n)
		if err != nil {
			return fmt.Errorf("%w: retired installation audit unavailable: %v", ErrRetiredState, err)
		}
		if n != 0 {
			return fmt.Errorf("%w: retired installation audit remains; do not ignore missing control tables", ErrRetiredState)
		}
	}
	legacyRows := false
	for _, table := range []string{"sync_cdc_checkpoint", "sync_deliveries", "sync_ck_deliveries", "sync_consumer_watermarks", "sync_analytics_bootstrap"} {
		if !present[table] {
			continue
		}
		n, err := count(table)
		if err != nil {
			return fmt.Errorf("%w: retired transport evidence unreadable: %v", ErrRetiredState, err)
		}
		legacyRows = legacyRows || n > 0
	}
	if legacyRows {
		var kafka int64
		var err error
		if present["sync_kafka_cdc_checkpoint"] {
			err = q.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM sync_kafka_cdc_checkpoint WHERE source_name='tickets-v1' AND bootstrap_complete=TRUE)").Scan(&kafka)
			if err != nil {
				return fmt.Errorf("%w: Kafka checkpoint unreadable: %v", ErrRetiredState, err)
			}
		}
		if kafka == 0 {
			return fmt.Errorf("%w: JetStream-only source has no initialized Kafka boundary; legacy cutover is retired", ErrRetiredState)
		}
	}

	return nil
}
