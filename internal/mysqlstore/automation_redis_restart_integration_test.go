//go:build integration && m2 && m6

package mysqlstore_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/flowlimit"
	"ticketpulse/internal/syncpipe"
	"time"
)

// Own-server restart is separate from a refused connection to an unused port.
// Persistence is deliberately off; a reset admits a fresh burst, never an infinite quota.
func TestM603ActualRedisRestartRetainsInputAndResetsBurst(t *testing.T) {
	if os.Getenv("TICKETPULSE_REDIS_ADDR") != "127.0.0.1:16381" {
		t.Fatal("owned Redis required")
	}
	control := func(mode string) {
		t.Helper()
		cmd := exec.Command("python3", "-B", "../../scripts/m6_redis.py", mode)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatal("owned Redis control", mode, err, string(out))
		}
		t.Log(string(out))
	}
	control("verify")
	m := m6setup(t)
	m6save(t, m, []automation.Rule{m6rule(1, "created", "assign", 3)}, 0, true)
	if _, err := syncpipe.Bootstrap(context.Background(), m.state, m.queue); err != nil {
		t.Fatal(err)
	}
	m.startCapture(t)
	config := flowlimit.Config{Global: flowlimit.Limit{Rate: .1, Burst: 2}, Organization: flowlimit.Limit{Rate: .1, Burst: 2}, Prefix: fmt.Sprintf("restart_%d", time.Now().UnixNano()), Algorithm: "token"}
	quota, err := flowlimit.NewRedis(os.Getenv("TICKETPULSE_REDIS_ADDR"), "", config)
	if err != nil {
		t.Fatal(err)
	}
	defer quota.Close()
	if ok, _, err := quota.Allow(context.Background(), 1, 2); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if ok, _, err := quota.Allow(context.Background(), 1, 1); err != nil || ok {
		t.Fatal("burst not exhausted", ok, err)
	}
	timeline := []map[string]any{}
	mark := func(stage string) {
		timeline = append(timeline, map[string]any{"stage": stage, "at": time.Now().UTC()})
	}
	stopped := false
	defer func() {
		if stopped {
			control("start")
		}
	}()
	control("stop")
	stopped = true
	mark("owned-server-stopped")
	auto := &syncpipe.AutoConsumer{Store: m.store, State: m.state, Queue: m.queue, Quota: quota}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- auto.Run(ctx) }()
	made := m.create(t, 1, request("redis-real-stop"))
	mark("user-commit-during-redis-outage")
	m.wait(t, "outage input published", func() bool {
		ends, e := m.queue.Progress(context.Background(), "auto")
		if e != nil {
			return false
		}
		lag := int64(0)
		for _, p := range ends {
			lag += p.Lag
		}
		return lag > 0
	})
	time.Sleep(300 * time.Millisecond)
	before, _ := m.service.Detail(context.Background(), 5, made.Ticket.ID)
	receipt, e := m.store.AutomationReceipt(context.Background(), 1, made.Ticket.ID, 1)
	if e != nil || receipt != nil || before.Ticket.Version != 1 {
		t.Fatal("outage ran business", before, receipt, e)
	}
	progressBefore, _ := m.queue.Progress(context.Background(), "auto")
	mark("no-effect-and-offset-retained")
	control("start")
	stopped = false
	mark("owned-server-restarted-empty-state")
	m.wait(t, "redis restored Auto retry", func() bool {
		r, e := m.store.AutomationReceipt(context.Background(), 1, made.Ticket.ID, 1)
		return e == nil && r != nil && r.State == "applied"
	})
	after, _ := m.service.Detail(context.Background(), 5, made.Ticket.ID)
	if after.Ticket.Version != 2 || len(after.History) != 2 {
		t.Fatal(after)
	}
	// The recovered action used one newly reset token; the second fits despite <10s old refill time.
	if ok, _, err := quota.Allow(context.Background(), 1, 1); err != nil || !ok {
		t.Fatal("fresh burst not demonstrable", ok, err)
	}
	if ok, _, err := quota.Allow(context.Background(), 1, 1); err != nil || ok {
		t.Fatal("reset removed quota bound", ok, err)
	}
	progressAfter, _ := m.queue.Progress(context.Background(), "auto")
	mark("reconciled-after-reset")
	cancel()
	select {
	case <-done:
	case <-time.After(6 * time.Second):
		t.Fatal("Auto stop")
	}
	m6evidence(t, m, "redis-real-restart", map[string]any{"timeline": timeline, "before": before, "after": after, "progress_before": progressBefore, "progress_after": progressAfter, "calls": quota.Calls.Load(), "reset_fresh_burst": true, "persistence": "off", "strict_failover_claim": false})
}
