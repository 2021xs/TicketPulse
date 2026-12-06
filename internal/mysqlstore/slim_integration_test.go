//go:build integration && m2 && m6

package mysqlstore_test

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"testing"
	"ticketpulse/internal/projection"
	"ticketpulse/internal/syncpipe"
)

func TestSlimNewInstallationHasOnlyCurrentTables(t *testing.T) {
	m := m6setup(t)
	if err := m.store.InstallNotifications(context.Background()); err != nil {
		t.Fatal(err)
	}
	gate, err := projection.ReadGate(context.Background(), m.db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = projection.Resume(context.Background(), m.db, *gate.FreezeID); err != nil {
		t.Fatal(err)
	}
	var minimal int
	if err = m.db.QueryRow("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE()").Scan(&minimal); err != nil || minimal != 24 {
		t.Fatal("minimal current installation", minimal, err)
	}
	if err = syncpipe.EnsureRebuildSchema(context.Background(), m.db); err != nil {
		t.Fatal(err)
	}
	var full int
	if err = m.db.QueryRow("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE()").Scan(&full); err != nil || full != 28 {
		t.Fatal("current installation with recovery", full, err)
	}
	rows, err := m.db.Query("SELECT table_name FROM information_schema.tables WHERE table_schema=DATABASE() ORDER BY table_name")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	names := []string{}
	for rows.Next() {
		var n string
		if err = rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		names = append(names, n)
	}
	if rows.Err() != nil {
		t.Fatal(rows.Err())
	}
	m6evidence(t, m, "slim-schema", map[string]any{"minimal": minimal, "full": full, "tables": names})
}
func TestSlimRetiredMetadataCannotResumeFrozenWrites(t *testing.T) {
	m := m6setup(t)
	ctx := context.Background()
	frozen, err := projection.Freeze(ctx, m.db, "retired state refusal")
	if err != nil {
		t.Fatal(err)
	}
	m.exec(t, "CREATE TABLE sync_projection_target_owners(id BIGINT PRIMARY KEY)")
	// Empty old metadata does not require an active protocol.
	if err = projection.RejectRetiredState(ctx, m.db); err != nil {
		t.Fatal(err)
	}
	m.exec(t, "INSERT INTO sync_projection_target_owners(id) VALUES(1)")
	if _, err = projection.Resume(ctx, m.db, *frozen.FreezeID); !errors.Is(err, projection.ErrRetiredState) {
		t.Fatal("retired state ignored", err)
	}
	actual, err := projection.ReadGate(ctx, m.db)
	if err != nil || actual.State != "FROZEN" || actual.Revision != frozen.Revision {
		t.Fatal("refusal advanced the gate", actual, err)
	}
	m.exec(t, "DELETE FROM sync_projection_target_owners")
	m.exec(t, "INSERT INTO sync_projection_control_log(operation,reference_id,details,occurred_at) VALUES('install_handoff_schema','old',JSON_OBJECT(),UTC_TIMESTAMP(6))")
	if err = projection.RejectRetiredState(ctx, m.db); !errors.Is(err, projection.ErrRetiredState) {
		t.Fatal("partial retired installation ignored", err)
	}
	auto := &syncpipe.AutoConsumer{Store: m.store, State: m.state, Queue: m.queue, Quota: allowTestQuota{}}
	if err = auto.Init(ctx); !errors.Is(err, projection.ErrRetiredState) {
		t.Fatal("Auto ignored retired installation", err)
	}
	rebuild := &syncpipe.Rebuilder{Store: m.state, Queue: m.queue}
	if _, err = rebuild.Create(ctx, syncpipe.RebuildOptions{ID: "refused", Target: "both", BatchSize: 2, OrganizationID: 1}); !errors.Is(err, projection.ErrRetiredState) {
		t.Fatal("recovery ignored retired installation", err)
	}
}
func TestSlimJetStreamOnlySourceCannotBootstrapKafka(t *testing.T) {
	m := newM2(t)
	before := polishEndOffsets(t, m)
	m.exec(t, "CREATE TABLE sync_cdc_checkpoint(id BIGINT PRIMARY KEY)")
	m.exec(t, "INSERT INTO sync_cdc_checkpoint(id) VALUES(1)")
	capture := polishCapture(m, "")
	if err := capture.Run(context.Background()); !errors.Is(err, projection.ErrRetiredState) {
		t.Fatal("legacy source implicitly initialized", err)
	}
	if _, err := m.state.Checkpoint(context.Background()); err != sql.ErrNoRows {
		t.Fatal("new Kafka progress created", err)
	}
	if !reflect.DeepEqual(before, polishEndOffsets(t, m)) {
		t.Fatal("retired source published records")
	}
}

func TestSlimRegistrationAuditSurvivesMissingRetiredTables(t *testing.T) {
	for _, operation := range []string{"register_ACTIVE", "register_PREPARED"} {
		t.Run(operation, func(t *testing.T) {
			m := m6setup(t)
			ctx := context.Background()
			g, err := projection.Freeze(ctx, m.db, "registration loss test")
			if err != nil {
				t.Fatal(err)
			}
			m.exec(t, "INSERT INTO sync_projection_control_log(operation,reference_id,details,occurred_at) VALUES(?,?,JSON_OBJECT(),UTC_TIMESTAMP(6))", operation, "old-version")
			if _, err = projection.Resume(ctx, m.db, *g.FreezeID); !errors.Is(err, projection.ErrRetiredState) {
				t.Fatal("lost registration was ignored", err)
			}
			actual, err := projection.ReadGate(ctx, m.db)
			if err != nil || actual.State != "FROZEN" || actual.Revision != g.Revision {
				t.Fatal("refusal changed gate", actual, err)
			}
		})
	}
}
func TestSlimUnrelatedAndIncompleteKafkaCheckpointCannotAdmitLegacy(t *testing.T) {
	m := newM2(t)
	ctx := context.Background()
	m.exec(t, "CREATE TABLE sync_cdc_checkpoint(id BIGINT PRIMARY KEY)")
	m.exec(t, "INSERT INTO sync_cdc_checkpoint(id) VALUES(1)")
	pos, err := syncpipe.CurrentPosition(ctx, m.db)
	if err != nil {
		t.Fatal(err)
	}
	m.exec(t, "INSERT INTO sync_kafka_cdc_checkpoint(source_name,server_uuid,binlog_file,binlog_pos,bootstrap_complete,updated_at) VALUES('other-source',?,?,?,TRUE,UTC_TIMESTAMP(6))", pos.ServerUUID, pos.File, pos.Pos)
	if err = projection.RejectRetiredState(ctx, m.db); !errors.Is(err, projection.ErrRetiredState) {
		t.Fatal("unrelated checkpoint admitted", err)
	}
	if err = m.state.SaveCheckpoint(ctx, pos, false); err != nil {
		t.Fatal(err)
	}
	if err = projection.RejectRetiredState(ctx, m.db); !errors.Is(err, projection.ErrRetiredState) {
		t.Fatal("incomplete legacy cutover admitted", err)
	}
	if err = m.state.SaveCheckpoint(ctx, pos, true); err != nil {
		t.Fatal(err)
	}
	if err = projection.RejectRetiredState(ctx, m.db); err != nil {
		t.Fatal("normal completed Kafka boundary rejected", err)
	}
}
func TestSlimMetadataInspectionIgnoresGroupConcatLimit(t *testing.T) {
	m := m6setup(t)
	ctx := context.Background()
	m.exec(t, "CREATE TABLE sync_projection_target_owners(id BIGINT PRIMARY KEY)")
	m.exec(t, "INSERT INTO sync_projection_target_owners(id) VALUES(1)")
	conn, err := m.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err = conn.ExecContext(ctx, "SET SESSION group_concat_max_len=4"); err != nil {
		t.Fatal(err)
	}
	if err = projection.RejectRetiredState(ctx, conn); !errors.Is(err, projection.ErrRetiredState) {
		t.Fatal("truncated metadata hid initialized old state", err)
	}
}
