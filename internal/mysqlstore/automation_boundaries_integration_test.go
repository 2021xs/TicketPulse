//go:build integration && m2 && m6

package mysqlstore_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/twmb/franz-go/pkg/kgo"
	"net/http"
	"net/http/httptest"
	"testing"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/httpapi"
	"ticketpulse/internal/mysqlstore"
	"ticketpulse/internal/projection"
	"ticketpulse/internal/search"
	"ticketpulse/internal/syncpipe"
	"ticketpulse/internal/ticket"
	"time"
)

func TestM601AutomationConfigCookieCSRFAndTenant(t *testing.T) {
	m := m6setup(t)
	server := httptest.NewServer(httpapi.NewWithOptions(m.service, m.store, nil, httpapi.Options{SessionTTL: time.Hour, Automation: m.store}))
	defer server.Close()
	manager := newBrowserClient(server)
	manager.login(t, "supervisor")
	a := m6rule(1, "created", "assign", 3)
	save := automation.SaveRequest{ExpectedRevision: 0, Enabled: true, Rules: []automation.Rule{a}}
	if r, _ := manager.send(t, http.MethodPut, "/api/v1/automation", save, server.URL, ""); r.StatusCode != 403 {
		t.Fatal("config missing CSRF accepted", r.StatusCode)
	}
	if r, _ := manager.send(t, http.MethodPut, "/api/v1/automation", save, server.URL, manager.csrf); r.StatusCode != 200 {
		t.Fatal("manager config failed", r.StatusCode)
	}
	if r, _ := manager.send(t, http.MethodPut, "/api/v1/automation", save, server.URL, manager.csrf); r.StatusCode != 409 {
		t.Fatal("config lost revision CAS", r.StatusCode)
	}
	save.ExpectedRevision = 1
	save.Rules[0].OperatorID = 6
	if r, _ := manager.send(t, http.MethodPut, "/api/v1/automation", save, server.URL, manager.csrf); r.StatusCode != 400 {
		t.Fatal("client operator accepted", r.StatusCode)
	}
	ordinary := newBrowserClient(server)
	ordinary.login(t, "alice")
	if r, _ := ordinary.send(t, http.MethodGet, "/api/v1/automation", nil, "", ""); r.StatusCode != 403 {
		t.Fatal("requester read rules", r.StatusCode)
	}
	save.Rules[0].OperatorID = 0
	if r, _ := ordinary.send(t, http.MethodPut, "/api/v1/automation", save, server.URL, ordinary.csrf); r.StatusCode != 403 {
		t.Fatal("requester edited rules", r.StatusCode)
	}
	org2, err := m.store.AutomationCatalog(context.Background(), 2)
	if err != nil || org2.Revision != 0 {
		t.Fatal("cross-tenant config changed", org2, err)
	}
	m6evidence(t, m, "config-http", map[string]any{"manager_write": 200, "csrf_missing": 403, "requester_read_write": 403, "client_identity": 400, "revision_conflict": 409, "org2": org2})
}

func m6record(t *testing.T, m *m2fixture, h ticket.History, offset int64) *kgo.Record {
	t.Helper()
	cp, err := m.state.Checkpoint(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	detail, err := m.service.Detail(context.Background(), 5, h.TicketID)
	if err != nil {
		t.Fatal(err)
	}
	e := syncpipe.Event{Schema: 2, Kind: "ticket", ID: fmt.Sprintf("boundary:%d", offset), Source: "binlog", TicketID: h.TicketID, Version: h.Version, EventAt: h.OccurredAt, Commit: &cp.Position, Document: search.FromTicket(detail.Ticket), History: &h}
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Topic: m.queue.Topic, Partition: 0, Offset: offset, Value: b}
}
func m6processor(t *testing.T, m *m2fixture) *syncpipe.AutoConsumer {
	t.Helper()
	if _, err := syncpipe.Bootstrap(context.Background(), m.state, m.queue); err != nil {
		t.Fatal(err)
	}
	c := &syncpipe.AutoConsumer{Store: m.store, State: m.state, Queue: m.queue, RetryBudget: time.Second, Quota: allowTestQuota{}}
	if err := c.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	return c
}
func TestM601PriorityNoMatchAndInvalidTargetTerminal(t *testing.T) {
	m := m6setup(t)
	a, b := m6rule(1, "created", "assign", 3), m6rule(2, "created", "assign", 11)
	m6save(t, m, []automation.Rule{a, b}, 0, true)
	c := m6processor(t, m)
	created := m.create(t, 1, request("tie"))
	h := m6history(t, m, created.Ticket.ID)
	if err := c.Process(context.Background(), m6record(t, m, h, 100)); err != nil {
		t.Fatal(err)
	}
	r, err := m.store.AutomationReceipt(context.Background(), 1, h.TicketID, h.Version)
	if err != nil || r == nil || r.Reason != "priority_tie" || len(r.Matches) != 2 {
		t.Fatal(r, err)
	}
	d, _ := m.service.Detail(context.Background(), 5, h.TicketID)
	if d.Ticket.Version != 1 {
		t.Fatal("tie produced effect")
	}
	a.Condition.Category = "device"
	m6save(t, m, []automation.Rule{a}, 1, true)
	created = m.create(t, 1, request("none"))
	h = m6history(t, m, created.Ticket.ID)
	if err = c.Process(context.Background(), m6record(t, m, h, 101)); err != nil {
		t.Fatal(err)
	}
	r, err = m.store.AutomationReceipt(context.Background(), 1, h.TicketID, h.Version)
	if err != nil || r != nil {
		t.Fatal("no-match persisted receipt", r, err)
	}
	a.Condition = automation.Condition{}
	a.Action.AssigneeID = 4
	m6save(t, m, []automation.Rule{a}, 2, true)
	created = m.create(t, 1, request("wrong-team"))
	h = m6history(t, m, created.Ticket.ID)
	if err = c.Process(context.Background(), m6record(t, m, h, 102)); err != nil {
		t.Fatal(err)
	}
	r, err = m.store.AutomationReceipt(context.Background(), 1, h.TicketID, h.Version)
	if err != nil || r == nil || r.Reason != "INVALID_ASSIGNEE" {
		t.Fatal(r, err)
	}
	m6evidence(t, m, "terminal-boundaries", map[string]any{"tie": "priority_tie", "no_match_receipt": false, "invalid_target": r})
}
func TestM601InstalledMetadataLossAndPipelineFailClosed(t *testing.T) {
	m := m6setup(t)
	m.create(t, 1, request("metadata-proof"))
	c := m6processor(t, m)
	if _, err := m.db.Exec("DELETE FROM sync_kafka_pipeline"); err != nil {
		t.Fatal(err)
	}
	if err := c.Init(context.Background()); err == nil {
		t.Fatal("lost pipeline initialized by Auto")
	}
	var rows int
	m.db.QueryRow("SELECT COUNT(*) FROM sync_kafka_pipeline").Scan(&rows)
	if rows != 0 {
		t.Fatal("identity silently recreated")
	}
	if _, err := m.db.Exec("DELETE FROM sync_projection_control_log WHERE operation='install_automation'"); err != nil {
		t.Fatal(err)
	}
	if err := mysqlstore.New(m.db).DetectAutomation(context.Background()); err == nil {
		t.Fatal("lost provenance accepted")
	}
	if err := m.store.InstallAutomation(context.Background()); err == nil {
		t.Fatal("causal metadata loss silently reinstalled")
	}
	m6evidence(t, m, "metadata-loss", map[string]any{"pipeline_rows": rows, "startup_refused": true})
}
func TestM601InstallationRetainsFreezeAndNoSilentRepair(t *testing.T) {
	m := newM2(t)
	projection.EnsureSchema(context.Background(), m.db)
	if err := m.store.InstallAutomation(context.Background()); err != nil {
		t.Fatal(err)
	}
	g, err := projection.ReadGate(context.Background(), m.db)
	if err != nil || g.State != "FROZEN" {
		t.Fatal(g, err)
	}
	if _, err = m.service.Create(context.Background(), 1, request("migration-frozen")); !errors.Is(err, ticket.ErrWritesFrozen) {
		t.Fatal("migration reopened writes", err)
	}
	if _, err = m.db.Exec("DROP TABLE auto_event_receipts"); err != nil {
		t.Fatal(err)
	}
	if err = m.store.InstallAutomation(context.Background()); err == nil {
		t.Fatal("lost receipts silently repaired")
	}
	m6evidence(t, m, "installation", map[string]any{"freeze": g, "lost_receipts_refused": true})
}
func TestM602NewLegacyAndIsolationPayloadImmutability(t *testing.T) {
	m := m6setup(t)
	m6save(t, m, []automation.Rule{m6rule(1, "created", "assign", 3)}, 0, true)
	c := m6processor(t, m)
	created := m.create(t, 1, request("new-legacy"))
	h := m6history(t, m, created.Ticket.ID)
	h.Origin = "legacy"
	h.Cause = nil
	r := m6record(t, m, h, 104)
	if err := c.Process(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	var topicID string
	m.db.QueryRow("SELECT topic_id FROM sync_kafka_pipeline").Scan(&topicID)
	isolation, err := m.store.AutomationIsolation(context.Background(), topicID, 0, 104)
	if err != nil || isolation.Reason != "new_legacy_history" {
		t.Fatal(isolation, err)
	}
	if err = c.Process(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	if err = m.store.AutomationIsolate(context.Background(), topicID, 0, 104, "tampered", []byte("different")); err == nil {
		t.Fatal("same offset accepted different payload")
	}
	m6evidence(t, m, "new-legacy", isolation)
}
func TestM603RetryBudgetRetainsUnfinishedInput(t *testing.T) {
	m := m6setup(t)
	m6save(t, m, []automation.Rule{m6rule(1, "created", "assign", 3)}, 0, true)
	c := m6processor(t, m)
	created := m.create(t, 1, request("budget"))
	h := m6history(t, m, created.Ticket.ID)
	record := m6record(t, m, h, 105)
	freeze, err := projection.Freeze(context.Background(), m.db, "retry budget test")
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Process(context.Background(), record); err == nil {
		t.Fatal("frozen input completed")
	}
	time.Sleep(1050 * time.Millisecond)
	if err = c.Process(context.Background(), record); err == nil || err.Error() != "AUTO_RETRY_BUDGET_EXHAUSTED: input retained; operator restart required" {
		t.Fatal(err)
	}
	if r, err := m.store.AutomationReceipt(context.Background(), 1, h.TicketID, h.Version); err != nil || r != nil {
		t.Fatal(r, err)
	}
	if _, err = projection.Resume(context.Background(), m.db, *freeze.FreezeID); err != nil {
		t.Fatal(err)
	}
	c = m6processor(t, m)
	if err = c.Process(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	r, _ := m.store.AutomationReceipt(context.Background(), 1, h.TicketID, h.Version)
	if r == nil || r.State != "applied" {
		t.Fatal(r)
	}
	m6evidence(t, m, "retry-budget", map[string]any{"budget_ms": 1000, "retained_input": true, "operator_restart_receipt": r})
}
