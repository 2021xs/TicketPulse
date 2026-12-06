//go:build integration && m2 && m6

package mysqlstore_test

import (
	"context"
	"fmt"
	"testing"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/flowlimit"
	"ticketpulse/internal/mysqlstore"
	"ticketpulse/internal/ticket"
	"time"
)

func TestM6ProductNotificationCurrentVersionRedisAndInflight(t *testing.T) {
	m := productSetup(t)
	set := m6save(t, m, []automation.Rule{notifyRule(1, "assignee_changed", "assignee")}, 0, true)
	var outcomes []map[string]any
	for _, first := range []string{"user", "auto"} {
		made := m.create(t, 1, request("notify-version-"+first))
		if _, err := m.service.Transfer(context.Background(), 5, ticket.TransferRequest{ActionRequest: ticket.ActionRequest{TicketID: made.Ticket.ID, ExpectedVersion: 1}, AssigneeID: 3}); err != nil {
			t.Fatal(err)
		}
		h := m6history(t, m, made.Ticket.ID)
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		type result struct {
			receipt automation.Receipt
			err     error
		}
		done := make(chan result, 1)
		userDone := make(chan error, 1)
		input := ticket.CommentRequest{ActionRequest: ticket.ActionRequest{TicketID: h.TicketID, ExpectedVersion: 2}, Content: "independent user comment"}
		var r automation.Receipt
		if first == "user" {
			block := m6HoldUser(t, m, 5)
			go func() {
				catalog, _ := m.store.AutomationCatalog(ctx, 1)
				r, err := m.store.ExecuteAutomation(ctx, catalog.Dataset, 1, h, set, set.Select(h), 8, 2048, nil)
				done <- result{r, err}
			}()
			m6WaitUserLock(t, m)
			if _, err := m.service.Comment(ctx, 1, input); err != nil {
				t.Fatal(err)
			}
			block.Rollback()
			got := <-done
			if got.err != nil || got.receipt.Reason != "stale_input" {
				t.Fatal(got)
			}
			r = got.receipt
		} else {
			block := m6HoldUser(t, m, 1)
			go func() { _, err := m.service.Comment(ctx, 1, input); userDone <- err }()
			m6WaitUserLock(t, m)
			var err error
			r, err = m6execute(t, m, h, set, nil)
			if err != nil || r.State != "applied" {
				t.Fatal(r, err)
			}
			block.Rollback()
			if err = <-userDone; err != nil {
				t.Fatal("notification unnecessarily changed version", err)
			}
		}
		cancel()
		d, err := m.service.Detail(context.Background(), 5, h.TicketID)
		if err != nil || d.Ticket.Version != 3 || len(d.History) != 3 {
			t.Fatal(d, err)
		}
		want := 0
		if first == "auto" {
			want = 1
		}
		if notificationCount(t, m, h.TicketID) != want {
			t.Fatal("version fence failed")
		}
		outcomes = append(outcomes, map[string]any{"first": first, "receipt": r, "detail": d, "notifications": want})
	}
	rule := notifyRule(2, "created", "creator")
	m6save(t, m, []automation.Rule{rule}, 1, true)
	c := m6processor(t, m)
	bad, err := flowlimit.NewRedis("127.0.0.1:16382", "", flowlimit.Config{Global: flowlimit.Limit{Rate: 10, Burst: 2}, Organization: flowlimit.Limit{Rate: 10, Burst: 2}, Prefix: fmt.Sprintf("notify_%d", time.Now().UnixNano()), Algorithm: "token"})
	if err != nil {
		t.Fatal(err)
	}
	defer bad.Close()
	c.Quota = bad
	made := m.create(t, 1, request("notify-redis"))
	h := m6history(t, m, made.Ticket.ID)
	if err = c.Process(context.Background(), m6record(t, m, h, 100)); err == nil {
		t.Fatal("Redis outage failed open")
	}
	if notificationCount(t, m, h.TicketID) != 0 {
		t.Fatal("quota failure sent notification")
	}
	c.Quota = nil
	c.Inflight = 1
	if err = c.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	arrived := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	c.Hooks = &mysqlstore.AutoHooks{BeforeReceipt: func() error { close(arrived); <-release; return nil }}
	go func() { done <- c.Process(context.Background(), m6record(t, m, h, 100)) }()
	<-arrived
	second := m.create(t, 1, request("notify-inflight"))
	sh := m6history(t, m, second.Ticket.ID)
	record := m6record(t, m, sh, 101)
	record.Partition = 1
	if err = c.Process(context.Background(), record); err == nil {
		t.Fatal("local inflight limit bypassed")
	}
	close(release)
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	c.Hooks = nil
	good, err := flowlimit.NewRedis("127.0.0.1:16381", "", flowlimit.Config{Global: flowlimit.Limit{Rate: 10, Burst: 2}, Organization: flowlimit.Limit{Rate: 10, Burst: 2}, Prefix: fmt.Sprintf("notify_good_%d", time.Now().UnixNano()), Algorithm: "token"})
	if err != nil {
		t.Fatal(err)
	}
	defer good.Close()
	c.Quota = good
	if err = c.Process(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	if notificationCount(t, m, second.Ticket.ID) != 1 || good.Calls.Load() == 0 {
		t.Fatal("notification did not use Redis")
	}
	m6evidence(t, m, "notify-version-quota", map[string]any{"schedules": outcomes, "redis_recovery_calls": good.Calls.Load(), "local_inflight_refused": true})
}

func TestM6ProductStateTriggersUseDomainHistory(t *testing.T) {
	m := productSetup(t)
	set := m6save(t, m, []automation.Rule{notifyRule(1, "awaiting_confirmation", "creator"), notifyRule(2, "reopened", "creator"), notifyRule(3, "closed", "creator")}, 0, true)
	made := m.create(t, 1, request("notify-domain-state"))
	id := made.Ticket.ID
	if _, err := m.service.Claim(context.Background(), 3, ticket.ActionRequest{TicketID: id, ExpectedVersion: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.service.Start(context.Background(), 3, ticket.ActionRequest{TicketID: id, ExpectedVersion: 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.service.Resolve(context.Background(), 3, ticket.ResolveRequest{ActionRequest: ticket.ActionRequest{TicketID: id, ExpectedVersion: 3}, ResolutionNote: "done"}); err != nil {
		t.Fatal(err)
	}
	var receipts []automation.Receipt
	execute := func(want int64) {
		h := m6history(t, m, id)
		r, err := m6execute(t, m, h, set, nil)
		if err != nil || r.RuleID != want || r.State != "applied" || r.OutputVersion != 0 {
			t.Fatal(r, err)
		}
		receipts = append(receipts, r)
	}
	execute(1)
	if _, err := m.service.Reopen(context.Background(), 1, ticket.ActionRequest{TicketID: id, ExpectedVersion: 4}); err != nil {
		t.Fatal(err)
	}
	execute(2)
	if _, err := m.service.Resolve(context.Background(), 3, ticket.ResolveRequest{ActionRequest: ticket.ActionRequest{TicketID: id, ExpectedVersion: 5}, ResolutionNote: "verified again"}); err != nil {
		t.Fatal(err)
	}
	execute(1)
	if _, err := m.service.Close(context.Background(), 1, ticket.ActionRequest{TicketID: id, ExpectedVersion: 6}); err != nil {
		t.Fatal(err)
	}
	execute(3)
	d, err := m.service.Detail(context.Background(), 5, id)
	if err != nil || d.Ticket.Version != 7 || len(d.History) != 7 || notificationCount(t, m, id) != 4 {
		t.Fatal(d, err)
	}
	m6evidence(t, m, "notify-domain", map[string]any{"receipts": receipts, "detail": d, "notifications": 4})
}
