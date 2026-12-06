//go:build integration && m2 && m6

package mysqlstore_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/httpapi"
	"ticketpulse/internal/mysqlstore"
	"ticketpulse/internal/projection"
	"ticketpulse/internal/syncpipe"
	"ticketpulse/internal/ticket"
	"time"
)

func productSetup(t *testing.T) *m2fixture {
	m := m6setup(t)
	if err := m.store.InstallNotifications(context.Background()); err != nil {
		t.Fatal(err)
	}
	gate, err := projection.ReadGate(context.Background(), m.db)
	if err != nil || gate.State != "FROZEN" {
		t.Fatal(gate, err)
	}
	if _, err = projection.Resume(context.Background(), m.db, *gate.FreezeID); err != nil {
		t.Fatal(err)
	}
	return m
}
func notifyRule(id int64, trigger, recipient string) automation.Rule {
	r := m6rule(id, trigger, "notify", 0)
	r.Action.Recipient = recipient
	r.Action.Title = "工单 {{ticket_no}}"
	r.Action.Content = "{{title}}：{{status}}"
	return r
}
func notificationCount(t *testing.T, m *m2fixture, id int64) int {
	t.Helper()
	var n int
	if err := m.db.QueryRow("SELECT COUNT(*) FROM notifications WHERE ticket_id=?", id).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}
func TestM6ProductNotificationAtomicReplayAndReceiptConflict(t *testing.T) {
	m := productSetup(t)
	set := m6save(t, m, []automation.Rule{notifyRule(1, "created", "creator")}, 0, true)
	made := m.create(t, 1, request("notification-atomic"))
	h := m6history(t, m, made.Ticket.ID)
	if _, err := m6execute(t, m, h, set, &mysqlstore.AutoHooks{BeforeReceipt: func() error { return errors.New("rollback notification before receipt") }}); err == nil {
		t.Fatal("fault missing")
	}
	if notificationCount(t, m, h.TicketID) != 0 {
		t.Fatal("notification escaped rollback")
	}
	if r, _ := m.store.AutomationReceipt(context.Background(), 1, h.TicketID, 1); r != nil {
		t.Fatal("receipt escaped rollback")
	}
	if _, err := m6execute(t, m, h, set, &mysqlstore.AutoHooks{AfterCommit: func() error { return errors.New("commit response lost") }}); err == nil {
		t.Fatal("commit fault missing")
	}
	r, err := m6execute(t, m, h, set, nil)
	if err != nil || r.State != "applied" || r.OutputVersion != 0 || r.EffectKind != "notification" {
		t.Fatal(r, err)
	}
	fresh := m.create(t, 1, request("notify-fresh-race"))
	fh := m6history(t, m, fresh.Ticket.ID)
	arrivals := make(chan struct{}, 8)
	release := make(chan struct{})
	results := make(chan error, 8)
	for i := 0; i < 8; i++ {
		go func() {
			_, err := m6execute(t, m, fh, set, &mysqlstore.AutoHooks{AfterFastRead: func() error { arrivals <- struct{}{}; <-release; return nil }})
			results <- err
		}()
	}
	for i := 0; i < 8; i++ {
		<-arrivals
	}
	close(release)
	for i := 0; i < 8; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if notificationCount(t, m, fh.TicketID) != 1 {
		t.Fatal("concurrent duplicate notification")
	}
	conflict := m.create(t, 1, request("notify-receipt-collision"))
	ch := m6history(t, m, conflict.Ticket.ID)
	staged := false
	winner, err := m6execute(t, m, ch, set, &mysqlstore.AutoHooks{AfterFastRead: func() error {
		if _, err := m.db.Exec("UPDATE users SET active=FALSE WHERE id=1"); err != nil {
			return err
		}
		_, err := m6execute(t, m, ch, set, nil)
		_, restore := m.db.Exec("UPDATE users SET active=TRUE WHERE id=1")
		if err != nil {
			return err
		}
		return restore
	}, BeforeReceipt: func() error { staged = true; return nil }})
	if err != nil || !staged || winner.Reason != "recipient_unavailable" || notificationCount(t, m, ch.TicketID) != 0 {
		t.Fatal("receipt collision leaked staged notification", winner, err)
	}
	d, err := m.service.Detail(context.Background(), 5, h.TicketID)
	if err != nil || d.Ticket.Version != 1 || len(d.History) != 1 || len(d.Comments) != 0 {
		t.Fatal(d, err)
	}
	m6evidence(t, m, "notify-atomic", map[string]any{"receipt": r, "detail": d, "notification_rows": notificationCount(t, m, h.TicketID), "concurrent_clients": 8, "collision_receipt": winner, "staged_rolled_back": staged})
}

func TestM6ProductNotificationIsolationAndCurrentPermission(t *testing.T) {
	m := productSetup(t)
	set := m6save(t, m, []automation.Rule{notifyRule(1, "assignee_changed", "assignee")}, 0, true)
	made := m.create(t, 1, request("notify-private"))
	_, err := m.service.Transfer(context.Background(), 5, ticket.TransferRequest{ActionRequest: ticket.ActionRequest{TicketID: made.Ticket.ID, ExpectedVersion: 1}, AssigneeID: 3})
	if err != nil {
		t.Fatal(err)
	}
	h := m6history(t, m, made.Ticket.ID)
	r, err := m6execute(t, m, h, set, nil)
	if err != nil || r.State != "applied" {
		t.Fatal(r, err)
	}
	inbox, err := m.store.Notifications(context.Background(), 3, 0)
	if err != nil || inbox.Unread != 1 || len(inbox.Items) != 1 || !inbox.Items[0].Accessible {
		t.Fatal(inbox, err)
	}
	id := inbox.Items[0].ID
	for _, user := range []int64{1, 2, 4, 9} {
		other, err := m.store.Notifications(context.Background(), user, 0)
		if err != nil || len(other.Items) != 0 || other.Unread != 0 {
			t.Fatal(user, other, err)
		}
		if err = m.store.ReadNotifications(context.Background(), user, id, false); !errors.Is(err, ticket.ErrForbidden) {
			t.Fatal("other user marked read", user, err)
		}
	}
	if err = m.store.ReadNotifications(context.Background(), 2, 0, true); err != nil {
		t.Fatal(err)
	}
	_, err = m.service.TransferTeam(context.Background(), 5, ticket.TeamTransferRequest{ActionRequest: ticket.ActionRequest{TicketID: h.TicketID, ExpectedVersion: 2}, TeamID: 20, Reason: "test current access after handoff"})
	if err != nil {
		t.Fatal(err)
	}
	hidden, err := m.store.Notifications(context.Background(), 3, 0)
	if err != nil || hidden.Items[0].Accessible || hidden.Items[0].TicketID != 0 || hidden.Items[0].Body != "" {
		t.Fatal("notification permission bypass", hidden, err)
	}
	if _, err = m.service.Detail(context.Background(), 3, h.TicketID); !errors.Is(err, ticket.ErrForbidden) {
		t.Fatal("detail bypass", err)
	}
	if err = m.store.ReadNotifications(context.Background(), 3, id, false); err != nil {
		t.Fatal(err)
	}
	if err = m.store.ReadNotifications(context.Background(), 3, id, false); err != nil {
		t.Fatal("read not idempotent", err)
	}
	read, _ := m.store.Notifications(context.Background(), 3, 0)
	if read.Unread != 0 {
		t.Fatal(read)
	}
	// A legitimate assignment followed by membership revocation must not send content.
	fresh := m.create(t, 1, request("notify-forbidden"))
	if _, err = m.service.Transfer(context.Background(), 5, ticket.TransferRequest{ActionRequest: ticket.ActionRequest{TicketID: fresh.Ticket.ID, ExpectedVersion: 1}, AssigneeID: 3}); err != nil {
		t.Fatal(err)
	}
	fh := m6history(t, m, fresh.Ticket.ID)
	if _, err = m.db.Exec("UPDATE team_members SET active=FALSE WHERE organization_id=1 AND user_id=3"); err != nil {
		t.Fatal(err)
	}
	forbidden, err := m6execute(t, m, fh, set, nil)
	if err != nil || forbidden.Reason != "recipient_forbidden" {
		t.Fatal(forbidden, err)
	}
	rule := notifyRule(2, "created", "assignee")
	set2 := m6save(t, m, []automation.Rule{rule}, 1, true)
	fresh2 := m.create(t, 1, request("notify-missing"))
	fh = m6history(t, m, fresh2.Ticket.ID)
	missing, err := m6execute(t, m, fh, set2, nil)
	if err != nil || missing.Reason != "recipient_missing" {
		t.Fatal(missing, err)
	}
	m6evidence(t, m, "notify-permission", map[string]any{"initial": inbox, "after_permission_loss": hidden, "read": read, "missing_recipient": missing, "other_user_mark_status": "forbidden"})
}

func TestM6ProductNotificationFreezeStateAndHTTP(t *testing.T) {
	m := productSetup(t)
	rule := notifyRule(1, "awaiting_confirmation", "creator")
	set := m6save(t, m, []automation.Rule{rule}, 0, true)
	made := m.create(t, 1, request("notify-resolved"))
	action := ticket.ActionRequest{TicketID: made.Ticket.ID, ExpectedVersion: 1}
	if _, err := m.service.Claim(context.Background(), 3, action); err != nil {
		t.Fatal(err)
	}
	if _, err := m.service.Start(context.Background(), 3, ticket.ActionRequest{TicketID: made.Ticket.ID, ExpectedVersion: 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.service.Resolve(context.Background(), 3, ticket.ResolveRequest{ActionRequest: ticket.ActionRequest{TicketID: made.Ticket.ID, ExpectedVersion: 3}, ResolutionNote: "done"}); err != nil {
		t.Fatal(err)
	}
	h := m6history(t, m, made.Ticket.ID)
	rule.Action.Content = "new content"
	m6save(t, m, []automation.Rule{rule}, 1, true)
	r, err := m6execute(t, m, h, set, nil)
	if err != nil || r.State != "applied" {
		t.Fatal(r, err)
	}
	inbox, _ := m.store.Notifications(context.Background(), 1, 0)
	if inbox.Items[0].Body == "new content" {
		t.Fatal("frozen input reinterpreted")
	}
	server := httptest.NewServer(httpapi.NewWithOptions(m.service, m.store, nil, httpapi.Options{SessionTTL: time.Hour, Automation: m.store, AutomationRecords: m.store, Notifications: m.store}))
	defer server.Close()
	user := newBrowserClient(server)
	user.login(t, "alice")
	if response, _ := user.send(t, http.MethodPost, "/api/v1/notifications/read", map[string]any{"all": true}, server.URL, ""); response.StatusCode != 403 {
		t.Fatal("missing csrf accepted")
	}
	if response, _ := user.send(t, http.MethodPost, "/api/v1/notifications/read", map[string]any{"all": true, "recipient_id": 3}, server.URL, user.csrf); response.StatusCode != 400 {
		t.Fatal("client recipient accepted")
	}
	if response, _ := user.send(t, http.MethodGet, "/api/v1/automation/records", nil, "", ""); response.StatusCode != 403 {
		t.Fatal("requester read records")
	}
	manager := newBrowserClient(server)
	manager.login(t, "supervisor")
	response, raw := manager.send(t, http.MethodGet, "/api/v1/automation/records?ticket_id="+jsonNumber(h.TicketID), nil, "", "")
	if response.StatusCode != 200 {
		t.Fatal(response.StatusCode, string(raw))
	}
	records, err := m.store.AutomationRecords(context.Background(), 5, 1, 1, h.TicketID)
	if err != nil || len(records.Items) != 1 || records.Items[0].RuleName != set.Rules[0].Name {
		t.Fatal(records, err)
	}
	// Cancel a real frozen input before its first execution, then re-enable for new roots.
	set2, err := m.store.AutomationRuleSet(context.Background(), 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	next := m.create(t, 1, request("notify-cancelled-root"))
	if _, err = m.service.Claim(context.Background(), 3, ticket.ActionRequest{TicketID: next.Ticket.ID, ExpectedVersion: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err = m.service.Start(context.Background(), 3, ticket.ActionRequest{TicketID: next.Ticket.ID, ExpectedVersion: 2}); err != nil {
		t.Fatal(err)
	}
	if _, err = m.service.Resolve(context.Background(), 3, ticket.ResolveRequest{ActionRequest: ticket.ActionRequest{TicketID: next.Ticket.ID, ExpectedVersion: 3}, ResolutionNote: "done"}); err != nil {
		t.Fatal(err)
	}
	nh := m6history(t, m, next.Ticket.ID)
	rule.Enabled = false
	m6save(t, m, []automation.Rule{rule}, 2, true)
	rule.Enabled = true
	m6save(t, m, []automation.Rule{rule}, 3, true)
	cancelled, err := m6execute(t, m, nh, set2, nil)
	if err != nil || cancelled.Reason != "rule_cancelled" {
		t.Fatal(cancelled, err)
	}
	m6evidence(t, m, "notify-http-freeze", map[string]any{"receipt": r, "inbox": inbox, "records": records, "cancelled": cancelled, "http_records_status": response.StatusCode})
}

func jsonNumber(n int64) string { b, _ := json.Marshal(n); return string(b) }

func TestM6ProductNotificationRealKafkaOffsetRecovery(t *testing.T) {
	m := productSetup(t)
	m6save(t, m, []automation.Rule{m6rule(1, "created", "assign", 3), notifyRule(2, "assignee_changed", "assignee")}, 0, true)
	if _, err := syncpipe.Bootstrap(context.Background(), m.state, m.queue); err != nil {
		t.Fatal(err)
	}
	consumer := &syncpipe.AutoConsumer{Store: m.store, State: m.state, Queue: m.queue, Depth: 8, Inflight: 2, Quota: allowTestQuota{}}
	var once sync.Once
	consumer.Observe = func(e syncpipe.Event, r automation.Receipt) error {
		var err error
		if r.EffectKind == "notification" {
			once.Do(func() { err = errors.New("notification committed before offset interruption") })
		}
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	m.startCapture(t)
	made := m.create(t, 1, request("notify-kafka-recovery"))
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("fault missing")
		}
	case <-time.After(15 * time.Second):
		t.Fatal("notify commit fault not reached")
	}
	cancel()
	before, _ := m.queue.Progress(context.Background(), "auto")
	consumer = &syncpipe.AutoConsumer{Store: m.store, State: m.state, Queue: m.queue, Depth: 8, Inflight: 2, Quota: allowTestQuota{}}
	ctx, cancel = context.WithCancel(context.Background())
	done = make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	m.wait(t, "notification restart offset caught up", func() bool {
		p, err := m.queue.Progress(context.Background(), "auto")
		if err != nil {
			return false
		}
		for _, x := range p {
			if x.Lag != 0 {
				return false
			}
		}
		return notificationCount(t, m, made.Ticket.ID) == 1
	})
	after, _ := m.queue.Progress(context.Background(), "auto")
	var original []byte
	var originalRef syncpipe.RecordRef
	ends, err := m.queue.Admin.ListEndOffsets(context.Background(), m.queue.Topic)
	if err != nil {
		t.Fatal(err)
	}
	for partition, limit := range ends[m.queue.Topic] {
		for offset := int64(0); offset < limit.Offset; offset++ {
			readCtx, readCancel := context.WithTimeout(context.Background(), 2*time.Second)
			ref := syncpipe.RecordRef{Topic: m.queue.Topic, Partition: partition, Offset: offset}
			body, readErr := m.queue.ReadRecord(readCtx, ref)
			readCancel()
			if readErr != nil {
				t.Fatal(readErr)
			}
			var event syncpipe.Event
			if err = json.Unmarshal(body, &event); err != nil {
				t.Fatal(err)
			}
			if event.TicketID == made.Ticket.ID && event.Version == 2 {
				original = body
				originalRef = ref
				break
			}
		}
		if original != nil {
			break
		}
	}
	if original == nil {
		t.Fatal("notification input absent from real Kafka")
	}
	replayRef, err := m.queue.PublishBytes(context.Background(), original, "notification-independent-offset-replay")
	if err != nil || replayRef == originalRef {
		t.Fatal(replayRef, err)
	}
	m.wait(t, "same business event new Kafka offset committed", func() bool {
		p, err := m.queue.Progress(context.Background(), "auto")
		if err != nil {
			return false
		}
		for _, x := range p {
			if x.Lag != 0 {
				return false
			}
		}
		return true
	})
	replayProgress, _ := m.queue.Progress(context.Background(), "auto")
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("consumer stop")
	}
	d, err := m.service.Detail(context.Background(), 5, made.Ticket.ID)
	if err != nil || d.Ticket.Version != 2 || len(d.History) != 2 || len(d.Comments) != 0 {
		t.Fatal("notify created ticket event", d, err)
	}
	c := m6processor(t, m)
	h := d.History[1]
	for _, offset := range []int64{100, 100, 101} {
		if err = c.Process(context.Background(), m6record(t, m, h, offset)); err != nil {
			t.Fatal(err)
		}
	}
	if notificationCount(t, m, made.Ticket.ID) != 1 {
		t.Fatal("offset identity duplicated notification")
	}
	m6evidence(t, m, "notify-kafka", map[string]any{"before_offsets": before, "after_offsets": after, "detail": d, "notification_rows": 1, "replayed_offsets": []int64{100, 100, 101}, "fault": "notification_and_receipt_committed_before_offset", "original_kafka_ref": originalRef, "replay_kafka_ref": replayRef, "replay_progress": replayProgress, "original_kafka_body": json.RawMessage(original)})
}
