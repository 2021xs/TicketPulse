//go:build integration && m2 && m6

package mysqlstore_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/mysqlstore"
	"ticketpulse/internal/ticket"
	"time"
)

// Hold only a user row in this test fixture to select which real business
// transaction reaches the ticket first. Neither production transaction changes.
func m6HoldUser(t *testing.T, m *m2fixture, id int64) *sql.Tx {
	t.Helper()
	tx, err := m.db.BeginTx(context.Background(), &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tx.Rollback() })
	var got int64
	if err = tx.QueryRow("SELECT id FROM users WHERE id=? FOR UPDATE", id).Scan(&got); err != nil {
		t.Fatal(err)
	}
	return tx
}
func m6WaitUserLock(t *testing.T, m *m2fixture) {
	t.Helper()
	m.wait(t, "real transaction blocked on current user lock", func() bool {
		var n int
		err := m.db.QueryRow("SELECT COUNT(*) FROM performance_schema.data_lock_waits w JOIN performance_schema.data_locks l ON w.REQUESTING_ENGINE_LOCK_ID=l.ENGINE_LOCK_ID WHERE l.OBJECT_SCHEMA=? AND l.OBJECT_NAME='users'", m.name).Scan(&n)
		return err == nil && n > 0
	})
}

func TestM601UserAndAutoConcurrentVersionFence(t *testing.T) {
	m := m6setup(t)
	set := m6save(t, m, []automation.Rule{m6rule(1, "created", "assign", 3)}, 0, true)
	var timelines []map[string]any
	for _, first := range []string{"user", "auto"} {
		made := m.create(t, 1, request("m6-concurrent-"+first))
		h := m6history(t, m, made.Ticket.ID)
		catalog, err := m.store.AutomationCatalog(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		type autoResult struct {
			Receipt automation.Receipt
			Err     error
		}
		autoDone := make(chan autoResult, 1)
		userDone := make(chan error, 1)
		started := time.Now().UTC()
		input := ticket.CommentRequest{ActionRequest: ticket.ActionRequest{TicketID: h.TicketID, ExpectedVersion: 1}, Content: "concurrent user operation"}
		var receipt automation.Receipt
		var userErr error
		if first == "user" {
			block := m6HoldUser(t, m, 5)
			go func() {
				r, e := m.store.ExecuteAutomation(ctx, catalog.Dataset, 1, h, set, set.Select(h), 8, 2048, nil)
				autoDone <- autoResult{r, e}
			}()
			m6WaitUserLock(t, m)
			if _, err = m.service.Comment(ctx, 1, input); err != nil {
				cancel()
				t.Fatal(err)
			}
			if err = block.Rollback(); err != nil {
				cancel()
				t.Fatal(err)
			}
			result := <-autoDone
			if result.Err != nil || result.Receipt.Reason != "stale_input" {
				cancel()
				t.Fatal(result)
			}
			receipt = result.Receipt
		} else {
			block := m6HoldUser(t, m, 1)
			go func() { _, e := m.service.Comment(ctx, 1, input); userDone <- e }()
			m6WaitUserLock(t, m)
			receipt, err = m.store.ExecuteAutomation(ctx, catalog.Dataset, 1, h, set, set.Select(h), 8, 2048, nil)
			if err != nil || receipt.State != "applied" {
				cancel()
				t.Fatal(receipt, err)
			}
			if err = block.Rollback(); err != nil {
				cancel()
				t.Fatal(err)
			}
			userErr = <-userDone
			if !errors.Is(userErr, ticket.ErrVersionConflict) {
				cancel()
				t.Fatal(userErr)
			}
		}
		cancel()
		final, err := m.service.Detail(context.Background(), 5, h.TicketID)
		if err != nil || final.Ticket.Version != 2 || len(final.History) != 2 {
			t.Fatal(final, err)
		}
		if first == "user" {
			if final.Ticket.AssigneeID != nil || len(final.Comments) != 1 || final.History[1].Cause.Origin != "user" || final.History[1].Cause.RootEventID == h.Cause.RootEventID {
				t.Fatal("Auto overwrote user effect", final)
			}
		} else if final.Ticket.AssigneeID == nil || *final.Ticket.AssigneeID != 3 || len(final.Comments) != 0 {
			t.Fatal("old user intent overwrote Auto", final)
		}
		userOutcome := "committed"
		if userErr != nil {
			userOutcome = "VERSION_CONFLICT"
		}
		timelines = append(timelines, map[string]any{"first_ticket_commit": first, "started": started, "completed": time.Now().UTC(), "receipt": receipt, "user_outcome": userOutcome, "final": final, "wait_proof": "performance_schema.data_lock_waits on this random schema"})
	}
	m6evidence(t, m, "user-auto-concurrency", timelines)
}

func TestM601ReceiptCollisionRollsBackStagedEffect(t *testing.T) {
	m := m6setup(t)
	set := m6save(t, m, []automation.Rule{m6rule(1, "created", "assign", 3)}, 0, true)
	made := m.create(t, 1, request("m6-receipt-collision"))
	h := m6history(t, m, made.Ticket.ID)
	staged := false
	var winner automation.Receipt
	hooks := &mysqlstore.AutoHooks{
		AfterFastRead: func() error {
			// Another real executor records a terminal invalid target while the
			// first has passed its fast read. Restore the target before it resumes.
			if _, err := m.db.Exec("UPDATE users SET active=FALSE WHERE id=3"); err != nil {
				return err
			}
			var err error
			winner, err = m6execute(t, m, h, set, nil)
			if _, restoreErr := m.db.Exec("UPDATE users SET active=TRUE WHERE id=3"); restoreErr != nil {
				return restoreErr
			}
			return err
		},
		BeforeReceipt: func() error { staged = true; return nil },
	}
	result, err := m6execute(t, m, h, set, hooks)
	if err != nil || !staged || winner.Reason != "INVALID_ASSIGNEE" || result.Reason != winner.Reason {
		t.Fatal(staged, winner, result, err)
	}
	final, err := m.service.Detail(context.Background(), 5, h.TicketID)
	if err != nil || final.Ticket.Version != 1 || final.Ticket.AssigneeID != nil || len(final.History) != 1 || len(final.Comments) != 0 {
		t.Fatal("staged effect survived unique conflict", final, err)
	}
	var count int
	if err = m.db.QueryRow("SELECT COUNT(*) FROM auto_event_receipts WHERE organization_id=1 AND ticket_id=?", h.TicketID).Scan(&count); err != nil || count != 1 {
		t.Fatal(count, err)
	}
	m6evidence(t, m, "receipt-conflict-full-rollback", map[string]any{"winner": winner, "returned": result, "staged_before_receipt": staged, "final": final, "receipt_rows": count, "schedule": "target unavailable -> terminal winner -> target restored -> staged effect -> final unique conflict -> full rollback"})
}
