//go:build integration

package mysqlstore_test

import (
	"bytes"
	"context"

	"encoding/json"
	"errors"
	"fmt"
	"io"

	"net/http"
	"net/http/httptest"

	"os"

	"path/filepath"
	"reflect"

	"sync"
	"testing"
	"time"

	"ticketpulse/internal/httpapi"
	"ticketpulse/internal/mysqlstore"
	"ticketpulse/internal/projection"

	"ticketpulse/internal/ticket"
)

func m403aSave(t *testing.T, name string, value any) {
	t.Helper()
	dir := os.Getenv("TICKETPULSE_M6_EVIDENCE_DIR")
	if dir == "" {
		t.Fatal("M4-03A evidence directory is required")
	}
	if err := os.MkdirAll(filepath.Join(dir, t.Name()), 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, t.Name(), name)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	out := json.NewEncoder(file)
	out.SetIndent("", "  ")
	if err = out.Encode(value); err != nil {
		t.Fatal(err)
	}
}
func m403aInstall(t *testing.T, f *fixture) {
	t.Helper()
	if err := projection.EnsureSchema(context.Background(), f.db); err != nil {
		t.Fatal(err)
	}
	f.store.RequireBusinessGate()
}
func m403aGate(t *testing.T, f *fixture) projection.Gate {
	t.Helper()
	g, err := projection.ReadGate(context.Background(), f.db)
	if err != nil {
		t.Fatal(err)
	}
	return g
}
func m403aFreeze(t *testing.T, f *fixture) projection.Gate {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	g, err := projection.Freeze(ctx, f.db, "M4-03A independent test")
	if err != nil || g.State != "FROZEN" || g.FreezeID == nil {
		t.Fatalf("freeze=%+v err=%v", g, err)
	}
	return g
}
func m403aWait(t *testing.T, label string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal(label + " deadline")
}

func TestM403ALegacyGateAndFrozenBusinessCoverage(t *testing.T) {
	f := newFixture(t)
	first := f.create(t, 1, request("m403a-legacy"))
	if _, err := projection.ReadGate(context.Background(), f.db); !projection.MissingTable(err) {
		t.Fatalf("legacy schema unexpectedly migrated: %v", err)
	}
	required := mysqlstore.New(f.db)
	required.RequireBusinessGate()
	_, err := required.Comment(context.Background(), 1, ticket.CommentRequest{ActionRequest: ticket.ActionRequest{TicketID: first.Ticket.ID, ExpectedVersion: 1}, Content: "required gate"})
	if err == nil {
		t.Fatal("required gate silently fell back")
	}
	m403aInstall(t, f)
	gate := m403aFreeze(t, f)

	before := map[string]int64{}
	for _, table := range []string{"tickets", "ticket_histories", "ticket_comments", "ticket_create_requests"} {
		var n int64
		if err := f.db.QueryRow("SELECT count(*) FROM " + table).Scan(&n); err != nil {
			t.Fatal(err)
		}
		before[table] = n
	}
	action := ticket.ActionRequest{TicketID: first.Ticket.ID, ExpectedVersion: 1}
	operations := map[string]func() error{
		"create":        func() error { _, e := f.service.Create(context.Background(), 1, request("m403a-frozen")); return e },
		"create_replay": func() error { _, e := f.service.Create(context.Background(), 1, request("m403a-legacy")); return e },
		"claim":         func() error { _, e := f.store.Claim(context.Background(), 3, action); return e },
		"start":         func() error { _, e := f.store.Start(context.Background(), 3, action); return e },
		"resolve": func() error {
			_, e := f.store.Resolve(context.Background(), 3, ticket.ResolveRequest{ActionRequest: action, ResolutionNote: "synthetic"})
			return e
		},
		"close":  func() error { _, e := f.store.Close(context.Background(), 1, action); return e },
		"reopen": func() error { _, e := f.store.Reopen(context.Background(), 1, action); return e },
		"transfer": func() error {
			_, e := f.store.Transfer(context.Background(), 5, ticket.TransferRequest{ActionRequest: action, AssigneeID: 3})
			return e
		},
		"transfer_team": func() error {
			_, e := f.store.TransferTeam(context.Background(), 5, ticket.TeamTransferRequest{ActionRequest: action, TeamID: 20, Reason: "synthetic"})
			return e
		},
		"management_reopen": func() error {
			_, e := f.store.ManagementReopen(context.Background(), 5, ticket.ManagementReopenRequest{ActionRequest: action, TeamID: 20, Reason: "synthetic"})
			return e
		},
		"manual_close": func() error {
			_, e := f.store.ManualClose(context.Background(), 5, ticket.ReasonRequest{ActionRequest: action, Reason: "synthetic"})
			return e
		},
		"comment": func() error {
			_, e := f.store.Comment(context.Background(), 1, ticket.CommentRequest{ActionRequest: action, Content: "synthetic"})
			return e
		},
	}
	refused := []string{}
	for name, operation := range operations {
		if err := operation(); !errors.Is(err, ticket.ErrWritesFrozen) {
			t.Fatalf("%s=%v", name, err)
		}
		refused = append(refused, name)
	}
	after := map[string]int64{}
	for table := range before {
		var n int64
		if err := f.db.QueryRow("SELECT count(*) FROM " + table).Scan(&n); err != nil {
			t.Fatal(err)
		}
		after[table] = n
	}
	if !reflect.DeepEqual(before, after) {
		t.Fatal("frozen writes changed business/history/comment rows")
	}
	server := httptest.NewServer(httpapi.New(f.service, f.store, nil))
	defer server.Close()
	httpCall := func(method, path string, body any, want int) []byte {
		data, _ := json.Marshal(body)
		req, _ := http.NewRequest(method, server.URL+path, bytes.NewReader(data))
		req.Header.Set("Authorization", "Bearer local-alice")
		req.Header.Set("Content-Type", "application/json")
		res, e := http.DefaultClient.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		defer res.Body.Close()
		out, _ := io.ReadAll(res.Body)
		if res.StatusCode != want {
			t.Fatalf("%s=%d body=%s", path, res.StatusCode, out)
		}
		return out
	}
	frozenBody := httpCall("POST", "/api/v1/tickets", request("m403a-http-frozen"), 503)
	if !bytes.Contains(frozenBody, []byte("BUSINESS_WRITES_FROZEN")) {
		t.Fatal("frozen HTTP error not recognizable")
	}
	httpCall("GET", fmt.Sprintf("/api/v1/tickets/%d", first.Ticket.ID), nil, 200)
	httpCall("GET", "/api/v1/tickets?view=created_by_me", nil, 200)
	httpCall("GET", "/healthz", nil, 200)
	httpCall("GET", "/readyz", nil, 200)

	browser := newBrowserClient(server)
	browser.login(t, "alice")
	logout, logoutBody := browser.send(t, "POST", "/api/v1/auth/logout", nil, server.URL, browser.csrf)
	if logout.StatusCode != 200 {
		t.Fatalf("maintenance logout=%d %s", logout.StatusCode, logoutBody)
	}
	if _, err := projection.Resume(context.Background(), f.db, "wrong-id"); err == nil {
		t.Fatal("stale resume ID accepted")
	}
	if m403aGate(t, f).State != "FROZEN" {
		t.Fatal("invalid resume opened gate")
	}
	if err := projection.EnsureSchema(context.Background(), f.db); err != nil {
		t.Fatal(err)
	}
	if g := m403aGate(t, f); g.FreezeID == nil || *g.FreezeID != *gate.FreezeID {
		t.Fatal("rerunnable migration cleared freeze")
	}
	if _, err := projection.Resume(context.Background(), f.db, *gate.FreezeID); err != nil {
		t.Fatal(err)
	}
	updated, err := f.service.Comment(context.Background(), 1, ticket.CommentRequest{ActionRequest: action, Content: "after resume"})
	if err != nil || updated.Ticket.Version != 2 {
		t.Fatalf("resumed comment=%+v err=%v", updated, err)
	}
	detail, err := f.service.Detail(context.Background(), 1, first.Ticket.ID)
	if err != nil || len(detail.History) != 2 || len(detail.Comments) != 1 {
		t.Fatalf("restored data=%+v err=%v", detail, err)
	}

	f.exec(t, "DROP TABLE sync_business_write_gate")
	if _, err = f.service.Create(context.Background(), 1, request("m403a-lost-gate")); err == nil {
		t.Fatal("metadata loss downgraded into legacy mode")
	}
	m403aSave(t, "coverage.json", map[string]any{"gate": gate, "refused": refused, "before": before, "after": after, "resumed_version": detail.Ticket.Version, "histories": len(detail.History), "comments": len(detail.Comments), "http_frozen": json.RawMessage(frozenBody), "metadata_loss_rejected": true})
}

func TestM403AFreezeDrainsActualTransactionAndConcurrentCreates(t *testing.T) {
	f := newFixture(t)
	m403aInstall(t, f)
	first := f.create(t, 1, request("m403a-drain"))
	blocker, err := f.db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Rollback()
	if _, err = blocker.Exec("UPDATE tickets SET title=title WHERE id=?", first.Ticket.ID); err != nil {
		t.Fatal(err)
	}
	writer := make(chan error, 1)
	go func() {
		_, err := f.service.Comment(context.Background(), 1, ticket.CommentRequest{ActionRequest: ticket.ActionRequest{TicketID: first.Ticket.ID, ExpectedVersion: 1}, Content: "in-flight actual comment"})
		writer <- err
	}()
	granted := func() bool {
		var n int
		_ = f.db.QueryRow("SELECT count(*) FROM performance_schema.data_locks WHERE OBJECT_SCHEMA=? AND OBJECT_NAME='sync_business_write_gate' AND LOCK_TYPE='RECORD' AND LOCK_MODE LIKE 'S%' AND LOCK_STATUS='GRANTED'", f.name).Scan(&n)
		return n > 0
	}
	m403aWait(t, "writer holding shared gate", granted)
	start := time.Now().UTC()
	type freezeResult struct {
		gate projection.Gate
		err  error
		at   time.Time
	}
	frozen := make(chan freezeResult, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		g, e := projection.Freeze(ctx, f.db, "drain race")
		frozen <- freezeResult{g, e, time.Now().UTC()}
	}()
	m403aWait(t, "freeze exclusive lock waiting", func() bool {
		var n int
		_ = f.db.QueryRow("SELECT count(*) FROM performance_schema.data_locks WHERE OBJECT_SCHEMA=? AND OBJECT_NAME='sync_business_write_gate' AND LOCK_STATUS='WAITING'", f.name).Scan(&n)
		return n > 0
	})
	select {
	case r := <-frozen:
		t.Fatalf("freeze confirmed before actual business transaction drained: %+v", r)
	default:
	}
	lockRows, err := f.db.Query("SELECT OBJECT_NAME,LOCK_MODE,LOCK_STATUS FROM performance_schema.data_locks WHERE OBJECT_SCHEMA=? AND OBJECT_NAME IN ('tickets','sync_business_write_gate')", f.name)
	if err != nil {
		t.Fatal(err)
	}
	locks := []map[string]string{}
	for lockRows.Next() {
		var name, mode, status string
		if err = lockRows.Scan(&name, &mode, &status); err != nil {
			t.Fatal(err)
		}
		locks = append(locks, map[string]string{"table": name, "mode": mode, "status": status})
	}
	lockRows.Close()
	var wg sync.WaitGroup
	results := make(chan error, 12)
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, e := f.service.Create(context.Background(), 1, request(fmt.Sprintf("m403a-race-%d", i)))
			results <- e
		}(i)
	}
	releaseAt := time.Now().UTC()
	if err = blocker.Commit(); err != nil {
		t.Fatal(err)
	}
	if err = <-writer; err != nil {
		t.Fatal(err)
	}
	r := <-frozen
	if r.err != nil || r.gate.State != "FROZEN" {
		t.Fatalf("freeze result=%+v", r)
	}
	wg.Wait()
	close(results)
	created, rejected := 0, 0
	for err := range results {
		if err == nil {
			created++
		} else if errors.Is(err, ticket.ErrWritesFrozen) {
			rejected++
		} else {
			t.Fatal(err)
		}
	}
	var late int
	if err = f.db.QueryRow("SELECT count(*) FROM ticket_histories WHERE occurred_at>?", *r.gate.FrozenAt).Scan(&late); err != nil {
		t.Fatal(err)
	}
	if late != 0 {
		t.Fatal("business history committed beyond freeze boundary")
	}
	counts := map[string]int64{}
	for _, table := range []string{"tickets", "ticket_histories", "ticket_comments"} {
		var n int64
		if err = f.db.QueryRow("SELECT count(*) FROM " + table).Scan(&n); err != nil {
			t.Fatal(err)
		}
		counts[table] = n
	}
	for i := 0; i < 20; i++ {
		if _, err = f.service.Create(context.Background(), 1, request(fmt.Sprintf("m403a-after-ack-%d", i))); !errors.Is(err, ticket.ErrWritesFrozen) {
			t.Fatalf("write after freeze confirmation=%v", err)
		}
	}
	if _, err = projection.Resume(context.Background(), f.db, *r.gate.FreezeID); err != nil {
		t.Fatal(err)
	}
	last := f.create(t, 1, request("m403a-after-resume"))
	if last.Ticket.ID <= first.Ticket.ID {
		t.Fatal("resume lost allocation/history")
	}
	m403aSave(t, "drain-race.json", map[string]any{"schema": f.name, "lock_observation": locks, "freeze_started_at": start, "blocker_released_at": releaseAt, "freeze_confirmed_at": r.at, "gate": r.gate, "inflight_comment_committed": true, "concurrent_creates": created, "concurrent_rejections": rejected, "counts_at_freeze": counts, "post_confirmation_rejections": 20, "late_histories": late, "resumed_ticket_id": last.Ticket.ID})
}
