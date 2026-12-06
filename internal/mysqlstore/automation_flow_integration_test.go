//go:build integration && m2 && m6

package mysqlstore_test

import (
	"context"
	"fmt"
	"testing"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/flowlimit"
	"ticketpulse/internal/syncpipe"
	"time"
)

func TestM603RedisFailureKeepsOffsetAndProtectsMySQL(t *testing.T) {
	m := m6setup(t)
	m6save(t, m, []automation.Rule{m6rule(1, "created", "assign", 3)}, 0, true)
	syncpipe.Bootstrap(context.Background(), m.state, m.queue)
	m.startCapture(t)
	config := flowlimit.Config{Global: flowlimit.Limit{Rate: 10, Burst: 2}, Organization: flowlimit.Limit{Rate: 10, Burst: 2}, Prefix: fmt.Sprintf("auto_%d", time.Now().UnixNano()), Algorithm: "token"}
	bad, err := flowlimit.NewRedis("127.0.0.1:16382", "", config)
	if err != nil {
		t.Fatal(err)
	}
	defer bad.Close()
	auto := &syncpipe.AutoConsumer{Store: m.store, State: m.state, Queue: m.queue, Quota: bad}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- auto.Run(ctx) }()
	ticket := m.create(t, 1, request("m6-redis-outage"))
	time.Sleep(400 * time.Millisecond)
	r, err := m.store.AutomationReceipt(context.Background(), 1, ticket.Ticket.ID, 1)
	if err != nil || r != nil {
		t.Fatal("quota outage executed", r, err)
	}
	progress, err := m.queue.Progress(context.Background(), "auto")
	if err != nil {
		t.Fatal(err)
	}
	lag := int64(0)
	for _, p := range progress {
		lag += p.Lag
	}
	if lag == 0 {
		t.Fatal("failed input offset advanced")
	}
	d, _ := m.service.Detail(context.Background(), 5, ticket.Ticket.ID)
	if d.Ticket.Version != 1 {
		t.Fatal("Redis outage leaked effect", d)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("stop timeout")
	}
	good, err := flowlimit.NewRedis("127.0.0.1:16381", "", config)
	if err != nil {
		t.Fatal(err)
	}
	defer good.Close()
	auto = &syncpipe.AutoConsumer{Store: m.store, State: m.state, Queue: m.queue, Quota: good}
	ctx, cancel = context.WithCancel(context.Background())
	done = make(chan error, 1)
	go func() { done <- auto.Run(ctx) }()
	m.wait(t, "quota restored replay", func() bool {
		r, e := m.store.AutomationReceipt(context.Background(), 1, ticket.Ticket.ID, 1)
		return e == nil && r != nil && r.State == "applied"
	})
	final, _ := m.service.Detail(context.Background(), 5, ticket.Ticket.ID)
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("stop")
	}
	m6evidence(t, m, "redis-outage", map[string]any{"failed_offset_lag": lag, "failed_progress": progress, "failure_history": d.History, "recovered": final, "redis_calls": good.Calls.Load()})
}
