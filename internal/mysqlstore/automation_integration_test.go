//go:build integration && m2 && m6

package mysqlstore_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/mysqlstore"
	"ticketpulse/internal/projection"
	"ticketpulse/internal/syncpipe"
	"ticketpulse/internal/ticket"
	"time"
)

func m6setup(t *testing.T) *m2fixture {
	m := newM2(t)
	if err := projection.EnsureSchema(context.Background(), m.db); err != nil {
		t.Fatal(err)
	}
	if err := m.store.InstallAutomation(context.Background()); err != nil {
		t.Fatal(err)
	}
	gate, err := projection.ReadGate(context.Background(), m.db)
	if err != nil || gate.FreezeID == nil {
		t.Fatal("installation must retain freeze", gate, err)
	}
	if _, err = projection.Resume(context.Background(), m.db, *gate.FreezeID); err != nil {
		t.Fatal(err)
	}
	return m
}
func m6rule(id int64, trigger, kind string, target int64) automation.Rule {
	return automation.Rule{ID: id, Name: fmt.Sprintf("rule%d", id), Priority: 100, Enabled: true, Trigger: trigger, Action: automation.Action{Kind: kind, AssigneeID: target, Weight: 1}}
}
func m6save(t *testing.T, m *m2fixture, rules []automation.Rule, expected int64, enabled bool) automation.RuleSet {
	t.Helper()
	set, err := m.store.SaveAutomation(context.Background(), 5, automation.SaveRequest{ExpectedRevision: expected, Enabled: enabled, Rules: rules})
	if err != nil {
		t.Fatal(err)
	}
	return set
}
func m6history(t *testing.T, m *m2fixture, id int64) ticket.History {
	t.Helper()
	d, err := m.service.Detail(context.Background(), 5, id)
	if err != nil {
		t.Fatal(err)
	}
	return d.History[len(d.History)-1]
}
func m6execute(t *testing.T, m *m2fixture, h ticket.History, set automation.RuleSet, hooks *mysqlstore.AutoHooks) (automation.Receipt, error) {
	t.Helper()
	c, err := m.store.AutomationCatalog(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	return m.store.ExecuteAutomation(context.Background(), c.Dataset, 1, h, set, set.Select(h), 8, 2048, hooks)
}
func m6evidence(t *testing.T, m *m2fixture, name string, v any) {
	t.Helper()
	dir := os.Getenv("TICKETPULSE_M6_EVIDENCE_DIR")
	if dir == "" {
		t.Fatal("M6 evidence directory required")
	}
	os.MkdirAll(dir, 0755)
	b, _ := json.MarshalIndent(map[string]any{"at": time.Now().UTC(), "schema": m.name, "case": name, "data": v}, "", "  ")
	path := filepath.Join(dir, t.Name()+"-"+name+".json")
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
}
func TestM601AtomicRollbackUnknownCommitAndConcurrentReplay(t *testing.T) {
	m := m6setup(t)
	set := m6save(t, m, []automation.Rule{m6rule(1, "created", "assign", 3)}, 0, true)
	created := m.create(t, 1, request("m6-atomic"))
	h := m6history(t, m, created.Ticket.ID)
	_, err := m6execute(t, m, h, set, &mysqlstore.AutoHooks{BeforeReceipt: func() error { return errors.New("before final receipt crash") }})
	if err == nil {
		t.Fatal("fault not reached")
	}
	d, _ := m.service.Detail(context.Background(), 5, h.TicketID)
	if d.Ticket.Version != 1 || len(d.History) != 1 {
		t.Fatal("transaction leaked", d)
	}
	_, err = m6execute(t, m, h, set, &mysqlstore.AutoHooks{AfterCommit: func() error { return errors.New("COMMIT accepted; response lost") }})
	if err == nil {
		t.Fatal("response loss not injected")
	}
	old, err := m6execute(t, m, h, set, nil)
	if err != nil || old.State != "applied" {
		t.Fatal(old, err)
	}
	var wg sync.WaitGroup
	results := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _, e := m6execute(t, m, h, set, nil); results <- e }()
	}
	wg.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
	d, _ = m.service.Detail(context.Background(), 5, h.TicketID)
	if d.Ticket.Version != 2 || len(d.History) != 2 || d.History[1].Cause == nil || d.History[1].Cause.RootEventID != h.Cause.RootEventID {
		t.Fatal(d)
	}
	m6evidence(t, m, "atomic", map[string]any{"initial": h, "final": d, "receipt": old, "replay_clients": 8, "faults": []string{"before_receipt_rollback", "commit_response_lost"}})
	fresh := m.create(t, 1, request("m6-race-fresh"))
	fh := m6history(t, m, fresh.Ticket.ID)
	arrivals := make(chan struct{}, 2)
	release := make(chan struct{})
	raceResults := make(chan error, 2)
	hook := &mysqlstore.AutoHooks{AfterFastRead: func() error { arrivals <- struct{}{}; <-release; return nil }}
	for i := 0; i < 2; i++ {
		go func() { _, err := m6execute(t, m, fh, set, hook); raceResults <- err }()
	}
	<-arrivals
	<-arrivals
	close(release)
	for i := 0; i < 2; i++ {
		if err := <-raceResults; err != nil {
			t.Fatal(err)
		}
	}
	rd, _ := m.service.Detail(context.Background(), 5, fh.TicketID)
	if rd.Ticket.Version != 2 || len(rd.History) != 2 {
		t.Fatal("concurrent fresh replay duplicated effects", rd)
	}
	m6evidence(t, m, "fresh-race", rd)
}
func TestM601ConfigFreezeDisablePermissionAndStaleInput(t *testing.T) {
	m := m6setup(t)
	rule := m6rule(1, "created", "assign", 3)
	set := m6save(t, m, []automation.Rule{rule}, 0, true)
	a := m.create(t, 1, request("m6-frozen"))
	h := m6history(t, m, a.Ticket.ID)
	rule.Action.AssigneeID = 11
	m6save(t, m, []automation.Rule{rule}, 1, true)
	r, err := m6execute(t, m, h, set, nil)
	if err != nil || r.State != "applied" {
		t.Fatal(r, err)
	}
	d, _ := m.service.Detail(context.Background(), 5, a.Ticket.ID)
	if *d.Ticket.AssigneeID != 3 {
		t.Fatal("replay changed rule version")
	}
	b := m.create(t, 1, request("m6-cancel"))
	bh := m6history(t, m, b.Ticket.ID)
	set2, err := m.store.AutomationRuleSet(context.Background(), 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	rule.Enabled = false
	m6save(t, m, []automation.Rule{rule}, 2, true)
	rule.Enabled = true
	m6save(t, m, []automation.Rule{rule}, 3, true)
	r, err = m6execute(t, m, bh, set2, nil)
	if err != nil || r.Reason != "rule_cancelled" {
		t.Fatal(r, err)
	}
	current, err := m.store.AutomationRuleSet(context.Background(), 1, 4)
	if err != nil {
		t.Fatal(err)
	}
	c := m.create(t, 1, request("m6-stale"))
	ch := m6history(t, m, c.Ticket.ID)
	if _, err = m.service.Comment(context.Background(), 1, ticket.CommentRequest{ActionRequest: ticket.ActionRequest{TicketID: c.Ticket.ID, ExpectedVersion: 1}, Content: "user intervened"}); err != nil {
		t.Fatal(err)
	}
	r, err = m6execute(t, m, ch, current, nil)
	if err != nil || r.Reason != "stale_input" {
		t.Fatal(r, err)
	}
	if _, err = m.store.SaveAutomation(context.Background(), 1, automation.SaveRequest{}); !errors.Is(err, ticket.ErrActionForbidden) {
		t.Fatal("requester edited rules", err)
	}
	freeze, err := projection.Freeze(context.Background(), m.db, "m6 freeze")
	if err != nil {
		t.Fatal(err)
	}
	_, err = m6execute(t, m, m6history(t, m, b.Ticket.ID), set2, nil)
	if !errors.Is(err, ticket.ErrWritesFrozen) && err != nil {
		t.Fatal(err)
	}
	if _, err = projection.Resume(context.Background(), m.db, *freeze.FreezeID); err != nil {
		t.Fatal(err)
	}
	m6evidence(t, m, "freeze", map[string]any{"frozen_assignee": 3, "cancelled_receipt": r, "rule_revisions": 4, "user_intervention": "stale_input"})
}
func TestM601KafkaCDCOffsetAndPostCommitRecovery(t *testing.T) {
	m := m6setup(t)
	comment := m6rule(2, "assignee_changed", "comment", 0)
	comment.Action.Content = "自动交接记录"
	set := m6save(t, m, []automation.Rule{m6rule(1, "created", "assign", 3), comment}, 0, true)
	if _, err := syncpipe.Bootstrap(context.Background(), m.state, m.queue); err != nil {
		t.Fatal(err)
	}
	consumer := &syncpipe.AutoConsumer{Store: m.store, State: m.state, Queue: m.queue, Depth: 8, Inflight: 2, Quota: allowTestQuota{}}
	var once sync.Once
	var injected bool
	consumer.Observe = func(e syncpipe.Event, r automation.Receipt) error {
		var failure error
		once.Do(func() { injected = true; failure = errors.New("post commit pre offset interruption") })
		return failure
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	m.startCapture(t)
	created := m.create(t, 1, request("m6-real-chain"))
	select {
	case err := <-done:
		if err == nil || !injected {
			t.Fatal("fault boundary", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Auto fault not reached")
	}
	cancel()
	before, _ := m.queue.Progress(context.Background(), "auto")
	consumer = &syncpipe.AutoConsumer{Store: m.store, State: m.state, Queue: m.queue, Depth: 8, Inflight: 2, Quota: allowTestQuota{}}
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	done = make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	m.wait(t, "real causal chain", func() bool {
		d, e := m.service.Detail(context.Background(), 5, created.Ticket.ID)
		return e == nil && d.Ticket.Version == 3 && len(d.Comments) == 1
	})
	d, _ := m.service.Detail(context.Background(), 5, created.Ticket.ID)
	if d.History[2].Cause.RuleSetRevision != set.Revision || d.History[2].Cause.ParentExecutionID != d.History[1].Cause.ExecutionID || len(d.History[2].Cause.Path) != 2 {
		t.Fatal(d.History)
	}
	m.wait(t, "auto offset caught up", func() bool {
		p, e := m.queue.Progress(context.Background(), "auto")
		if e != nil {
			return false
		}
		for _, x := range p {
			if x.Lag != 0 {
				return false
			}
		}
		return true
	})
	after, _ := m.queue.Progress(context.Background(), "auto")
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Auto stop timeout")
	}
	m6evidence(t, m, "cdc-kafka", map[string]any{"history": d.History, "before_offsets": before, "after_offsets": after, "fault": "commit_before_offset", "comments": d.Comments})
}
