//go:build integration && m2 && m3 && m4 && m403b && m403c1 && m403c2 && m403c3 && m6

package mysqlstore_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/projection"
	"ticketpulse/internal/readruntime"
	"ticketpulse/internal/ticket"
	"time"
)

// This fixture installs M6 before starting any API writer, then uses the actual
// M4 process inventory and forward/rollback protocol with Auto still running.
func TestM6FinalAutomationAcrossReadRoundtrip(t *testing.T) {
	f := m403c2NewAt(t, "", func(s *m3fixture) {
		for _, fn := range []func(context.Context, *sql.DB) error{projection.EnsureReadControlSchema, projection.EnsureReadRuntimeSchema, projection.EnsureReadRollbackSchema} {
			if err := fn(context.Background(), s.db); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.store.InstallAutomation(context.Background()); err != nil {
			t.Fatal(err)
		}
		g, err := projection.ReadGate(context.Background(), s.db)
		if err != nil || g.FreezeID == nil {
			t.Fatal(g, err)
		}
		if _, err = projection.Resume(context.Background(), s.db, *g.FreezeID); err != nil {
			t.Fatal(err)
		}
		comment := m6rule(2, "assignee_changed", "comment", 0)
		comment.Action.Content = "跨投影切换的自动交接记录"
		m6save(t, s.m2fixture, []automation.Rule{m6rule(1, "created", "assign", 3), comment}, 0, true)
	})
	autoPath := os.Getenv("TICKETPULSE_AUTO_BINARY")
	if autoPath == "" {
		t.Fatal("owned Auto binary required")
	}
	hash, err := readruntime.HashFile(autoPath)
	if err != nil {
		t.Fatal(err)
	}
	f.scope.OtherExecutables = append(f.scope.OtherExecutables, readruntime.Artifact{Path: autoPath, SHA256: hash})
	auto := m6StartBinary(t, f.x.f.m2fixture, autoPath, []string{"-limiter=none"}, "switch-auto")
	defer auto.stop(t, false)
	b, _ := c3Forward(t, f)
	madeRaw, _ := f.http(t, b, http.MethodPost, "/api/v1/tickets", "local-alice", request("m6-switch-B"), 201)
	var made ticket.CreateResult
	if err = json.Unmarshal(madeRaw, &made); err != nil {
		t.Fatal(err)
	}
	m403bWait(t, "M6 cascade on B", func() bool {
		d, e := f.x.f.service.Detail(context.Background(), 5, made.Ticket.ID)
		return e == nil && d.Ticket.Version == 3 && len(d.Comments) == 1
	})
	before, _ := f.x.f.service.Detail(context.Background(), 5, made.Ticket.ID)
	c3Both(t, f)
	c3Plan(t, f, "m6_rollback")
	c3Proof(t, f, "m6_rollback")
	b.stop(t, false)
	f.drain(t, "m6_rollback")
	f.commit(t, "m6_rollback")
	a := f.startAPI(t, "active_original", false, nil, nil)
	a.ready(t)
	f.observe(t, "m6_rollback", a)
	f.resume(t, "m6_rollback", a)
	after, _ := f.x.f.service.Detail(context.Background(), 5, made.Ticket.ID)
	if after.Ticket.Version != before.Ticket.Version || len(after.History) != len(before.History) {
		t.Fatal("switch retriggered prior automation", after)
	}
	createdRaw, _ := f.http(t, a, http.MethodPost, "/api/v1/tickets", "local-alice", request("m6-switch-A"), 201)
	var created ticket.CreateResult
	json.Unmarshal(createdRaw, &created)
	m403bWait(t, "M6 cascade after rollback", func() bool {
		d, e := f.x.f.service.Detail(context.Background(), 5, created.Ticket.ID)
		return e == nil && d.Ticket.Version == 3 && len(d.Comments) == 1
	})
	reports := c3Both(t, f)
	var receipts int
	if err = f.x.f.db.QueryRow("SELECT COUNT(*) FROM auto_event_receipts WHERE JSON_UNQUOTE(JSON_EXTRACT(result,'$.state'))='applied'").Scan(&receipts); err != nil || receipts != 4 {
		t.Fatal(receipts, err)
	}
	final, _ := f.x.f.service.Detail(context.Background(), 5, created.Ticket.ID)
	for _, d := range []ticket.Detail{after, final} {
		if len(d.History) != 3 || d.History[2].Cause == nil || len(d.History[2].Cause.Path) != 2 || d.History[2].Cause.RootEventID != d.History[0].Cause.RootEventID {
			t.Fatal("causal evidence incomplete", d)
		}
	}
	m6evidence(t, f.x.f.m2fixture, "read-roundtrip", map[string]any{"selection": mustSelection(t, f.x.f.db), "B_ticket": after, "A_ticket": final, "applied_receipts": receipts, "both_reports": reports, "auto_process": auto.cmd.Process.Pid, "auto_log": filepath.Base(auto.log), "at": time.Now().UTC(), "legacy_snapshot_effects": 0})
}
