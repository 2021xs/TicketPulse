//go:build integration && m2 && m6

package mysqlstore_test

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/twmb/franz-go/pkg/kgo"
	"testing"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/causal"
	"ticketpulse/internal/mysqlstore"
	"ticketpulse/internal/search"
	"ticketpulse/internal/syncpipe"
	"ticketpulse/internal/ticket"
	"time"
)

func TestM602RealIndirectLoopReplayAndRestart(t *testing.T) {
	m := m6setup(t)
	a := m6rule(1, "created", "assign", 3)
	b := m6rule(2, "assignee_changed", "assign", 11)
	b.Condition.AssigneeID = 3
	c := m6rule(3, "assignee_changed", "assign", 3)
	c.Condition.AssigneeID = 11
	m6save(t, m, []automation.Rule{a, b, c}, 0, true)
	syncpipe.Bootstrap(context.Background(), m.state, m.queue)
	m.startCapture(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	auto := &syncpipe.AutoConsumer{Store: m.store, State: m.state, Queue: m.queue, Depth: 8, Quota: allowTestQuota{}}
	go func() { done <- auto.Run(ctx) }()
	created := m.create(t, 1, request("m6-loop-real"))
	m.wait(t, "A B C then B cycle refusal", func() bool {
		r, e := m.store.AutomationReceipt(context.Background(), 1, created.Ticket.ID, 4)
		return e == nil && r != nil && r.Reason == "cycle_detected"
	})
	d, _ := m.service.Detail(context.Background(), 5, created.Ticket.ID)
	if d.Ticket.Version != 4 || len(d.History) != 4 || len(d.History[3].Cause.Path) != 3 {
		t.Fatal(d)
	}
	root := d.History[0].Cause.RootEventID
	for i, h := range d.History {
		if h.Cause == nil || h.Cause.RootEventID != root || len(h.Cause.Path) != i {
			t.Fatal("causal path lost", d.History)
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("auto shutdown")
	}
	m.stopCapture(t)
	// Recreate API Store/Service (same DB); it must detect and preserve installed metadata.
	store := mysqlstore.New(m.db)
	if err := store.DetectAutomation(context.Background()); err != nil {
		t.Fatal(err)
	}
	service, err := ticket.NewService(store, m.routing)
	if err != nil {
		t.Fatal(err)
	}
	m.store = store
	m.service = service
	m.startCapture(t)
	ctx, cancel = context.WithCancel(context.Background())
	done = make(chan error, 1)
	auto = &syncpipe.AutoConsumer{Store: store, State: m.state, Queue: m.queue, Quota: allowTestQuota{}}
	go func() { done <- auto.Run(ctx) }()
	// Same immutable body under a new Kafka offset; execution identity stays unchanged.
	original := d.History[3]
	e := syncpipe.Event{Schema: 2, Kind: "ticket", Source: "binlog", ID: "replayed-transport", TicketID: d.Ticket.ID, Version: 4, EventAt: d.Ticket.UpdatedAt, Document: search.FromTicket(d.Ticket), History: &original}
	cp, _ := m.state.Checkpoint(context.Background())
	e.Commit = &cp.Position
	ref, err := m.queue.Publish(context.Background(), e)
	if err != nil {
		t.Fatal(err)
	}
	m.wait(t, "new offset replay processed", func() bool {
		p, e := m.queue.Progress(context.Background(), "auto")
		if e != nil {
			return false
		}
		for _, x := range p {
			if x.Partition == ref.Partition {
				return x.Committed > ref.Offset
			}
		}
		return false
	})
	again, _ := m.service.Detail(context.Background(), 5, d.Ticket.ID)
	if again.Ticket.Version != 4 {
		t.Fatal("replay altered effect", again)
	}
	// A legitimate independent user transfer starts a new root and permits the rules again.
	_, err = m.service.Transfer(context.Background(), 5, ticket.TransferRequest{ActionRequest: ticket.ActionRequest{TicketID: d.Ticket.ID, ExpectedVersion: 4}, AssigneeID: 11})
	if err != nil {
		t.Fatal(err)
	}
	m.wait(t, "independent root cascade", func() bool {
		r, e := m.store.AutomationReceipt(context.Background(), 1, d.Ticket.ID, 7)
		return e == nil && r != nil && r.Reason == "cycle_detected"
	})
	final, _ := m.service.Detail(context.Background(), 5, d.Ticket.ID)
	if final.History[4].Cause.RootEventID == root || len(final.History[4].Cause.Path) != 0 || final.Ticket.Version != 7 {
		t.Fatal(final)
	}
	offsets, _ := m.queue.Progress(context.Background(), "auto")
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("auto stop")
	}
	m6evidence(t, m, "loop-restart", map[string]any{"initial_chain": d.History, "new_offset": ref, "final": final, "offsets": offsets, "restarts": []string{"api_store", "cdc", "auto"}})
}
func TestM602RealDepthMissingIdentitySnapshotAndSourceIsolation(t *testing.T) {
	m := m6setup(t)
	comment := m6rule(1, "created", "comment", 0)
	comment.Action.Content = "first"
	next := m6rule(2, "commented", "comment", 0)
	next.Action.Content = "next"
	m6save(t, m, []automation.Rule{comment, next}, 0, true)
	syncpipe.Bootstrap(context.Background(), m.state, m.queue)
	m.startCapture(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	auto := &syncpipe.AutoConsumer{Store: m.store, State: m.state, Queue: m.queue, Depth: 1, Quota: allowTestQuota{}}
	go func() { done <- auto.Run(ctx) }()
	created := m.create(t, 1, request("m6-depth-real"))
	m.wait(t, "depth refusal", func() bool {
		r, e := m.store.AutomationReceipt(context.Background(), 1, created.Ticket.ID, 2)
		return e == nil && r != nil && r.Reason == "depth_exceeded"
	})
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("stop")
	}
	d, _ := m.service.Detail(context.Background(), 5, created.Ticket.ID)
	auto = &syncpipe.AutoConsumer{Store: m.store, State: m.state, Queue: m.queue, Quota: allowTestQuota{}}
	if err := auto.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	cp, _ := m.state.Checkpoint(context.Background())
	h := d.History[1]
	base := syncpipe.Event{Schema: 2, Kind: "ticket", Source: "binlog", ID: "invalid-cause-probe", Commit: &cp.Position, TicketID: d.Ticket.ID, Version: d.Ticket.Version, EventAt: d.Ticket.UpdatedAt, Document: search.FromTicket(d.Ticket), History: &h}
	variants := []string{"missing", "truncated", "illegal_id", "oversize", "wrong_parent"}
	for i, name := range variants {
		copy := h
		cause := *h.Cause
		cause.Path = append([]causal.Step{}, cause.Path...)
		copy.Cause = &cause
		switch name {
		case "missing":
			copy.Cause = nil
		case "truncated":
			cause.Path = nil
		case "illegal_id":
			cause.ExecutionID = "bad"
		case "oversize":
			cause.RootEventID = fmt.Sprintf("%05000d", 1)
		case "wrong_parent":
			cause.ParentExecutionID = causal.Identity("fake", 1, 1, 1)
		}
		e := base
		e.History = &copy
		b, _ := json.Marshal(e)
		if err := auto.Process(context.Background(), &kgo.Record{Topic: m.queue.Topic, Partition: 0, Offset: int64(100 + i), Value: b}); err != nil {
			t.Fatal(name, err)
		}
	}
	snap := base
	snap.Source = "snapshot"
	raw, _ := json.Marshal(snap)
	if err := auto.Process(context.Background(), &kgo.Record{Partition: 0, Offset: 200, Value: raw}); err != nil {
		t.Fatal(err)
	}
	var count int
	m.db.QueryRow("SELECT COUNT(*) FROM auto_isolations").Scan(&count)
	if count != len(variants) {
		t.Fatal("isolations", count)
	}
	after, _ := m.service.Detail(context.Background(), 5, d.Ticket.ID)
	if after.Ticket.Version != 2 {
		t.Fatal("invalid body/snapshot executed", after)
	}
	m6evidence(t, m, "depth-isolation", map[string]any{"history": after.History, "isolations": count, "cases": variants, "snapshot_effects": 0})
}
