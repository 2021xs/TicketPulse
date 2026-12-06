//go:build integration && m2 && m6

package mysqlstore_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/httpapi"
	"ticketpulse/internal/ticket"
)

func TestFinalPolishListFiltersBeforePagination(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	var active []int64
	for i := 0; i < 3; i++ {
		made := f.create(t, 1, request("polish-active-"+string(rune('a'+i))))
		claimed, err := f.service.Claim(ctx, 3, ticket.ActionRequest{TicketID: made.Ticket.ID, ExpectedVersion: 1})
		if err != nil {
			t.Fatal(err)
		}
		if i == 1 {
			if _, err = f.service.Start(ctx, 3, ticket.ActionRequest{TicketID: made.Ticket.ID, ExpectedVersion: claimed.Ticket.Version}); err != nil {
				t.Fatal(err)
			}
		}
		active = append(active, made.Ticket.ID)
	}
	unassigned := f.create(t, 1, request("polish-unassigned"))
	// Newer closed tickets fill the unfiltered first page. Older actionable
	// tickets must still be returned by the SQL filter, not lost after paging.
	for i := 0; i < 12; i++ {
		made := f.create(t, 1, request("polish-closed-"+string(rune('a'+i))))
		r, err := f.service.Claim(ctx, 3, ticket.ActionRequest{TicketID: made.Ticket.ID, ExpectedVersion: 1})
		if err != nil {
			t.Fatal(err)
		}
		r, err = f.service.Start(ctx, 3, ticket.ActionRequest{TicketID: made.Ticket.ID, ExpectedVersion: r.Ticket.Version})
		if err != nil {
			t.Fatal(err)
		}
		r, err = f.service.Resolve(ctx, 3, ticket.ResolveRequest{ActionRequest: ticket.ActionRequest{TicketID: made.Ticket.ID, ExpectedVersion: r.Ticket.Version}, ResolutionNote: "已解决合成问题"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.service.Close(ctx, 1, ticket.ActionRequest{TicketID: made.Ticket.ID, ExpectedVersion: r.Ticket.Version}); err != nil {
			t.Fatal(err)
		}
	}
	q := ticket.ListRequest{View: ticket.ViewAssignedToMe, Page: 1, PageSize: 2, Statuses: []string{ticket.StatusPending, ticket.StatusInProgress}}
	first, err := f.service.List(ctx, 3, q)
	if err != nil || first.Total != 3 || len(first.Items) != 2 || !first.HasMore {
		t.Fatal(first, err)
	}
	q.Page = 2
	last, err := f.service.List(ctx, 3, q)
	if err != nil || last.Total != 3 || len(last.Items) != 1 || last.HasMore {
		t.Fatal(last, err)
	}
	ids := map[int64]bool{}
	for _, row := range append(first.Items, last.Items...) {
		if row.Status == ticket.StatusClosed || ids[row.ID] {
			t.Fatal("incorrect page", row)
		}
		ids[row.ID] = true
	}
	for _, id := range active {
		if !ids[id] {
			t.Fatal("missing older task", id)
		}
	}
	pending, err := f.service.List(ctx, 3, ticket.ListRequest{View: ticket.ViewTeamPending, Page: 1, PageSize: 10, Unassigned: true})
	if err != nil || pending.Total != 1 || pending.Items[0].ID != unassigned.Ticket.ID {
		t.Fatal(pending, err)
	}
	other, err := f.service.List(ctx, 9, q)
	if err != nil || other.Total != 0 {
		t.Fatal("other organization leaked", other, err)
	}
	if _, err = f.service.List(ctx, 3, ticket.ListRequest{View: ticket.ViewAssignedToMe, Page: 1, PageSize: 10, Statuses: []string{"invalid"}}); err == nil {
		t.Fatal("invalid state accepted")
	}
}

func TestFinalPolishRecordsFrozenFiltersAndBounds(t *testing.T) {
	m := productSetup(t)
	ctx := context.Background()
	rule := notifyRule(1, "created", "creator")
	rule.Name = "原始规则%甲"
	set := m6save(t, m, []automation.Rule{rule}, 0, true)
	var first ticket.Ticket
	for i := 0; i < 28; i++ {
		made := m.create(t, 1, request(fmt.Sprintf("polish-record-%02d", i)))
		if i == 0 {
			first = made.Ticket
		}
		h := m6history(t, m, made.Ticket.ID)
		if receipt, err := m6execute(t, m, h, set, nil); err != nil || receipt.State != "applied" {
			t.Fatal(receipt, err)
		}
	}
	rule.Name = "后来修改的规则"
	next := m6save(t, m, []automation.Rule{rule}, set.Revision, true)
	made := m.create(t, 1, request("polish-latest-rule"))
	if _, err := m6execute(t, m, m6history(t, m, made.Ticket.ID), next, nil); err != nil {
		t.Fatal(err)
	}
	stale := m.create(t, 1, request("polish-skipped-record"))
	h := m6history(t, m, stale.Ticket.ID)
	if _, err := m.service.Comment(ctx, 1, ticket.CommentRequest{ActionRequest: ticket.ActionRequest{TicketID: stale.Ticket.ID, ExpectedVersion: 1}, Content: "更新发生在旧通知之前"}); err != nil {
		t.Fatal(err)
	}
	if receipt, err := m6execute(t, m, h, next, nil); err != nil || receipt.State != "skipped" || receipt.Reason != "stale_input" {
		t.Fatal(receipt, err)
	}
	filter := automation.RecordFilter{RuleName: "规则%", State: "applied"}
	page1, err := m.store.AutomationRecords(ctx, 5, 1, 0, 0, filter)
	if err != nil || len(page1.Items) != 25 || !page1.HasMore {
		t.Fatal(page1, err)
	}
	page2, err := m.store.AutomationRecords(ctx, 5, 2, 0, 0, filter)
	if err != nil || len(page2.Items) != 3 || page2.HasMore {
		t.Fatal(page2, err)
	}
	for _, row := range append(page1.Items, page2.Items...) {
		if row.RuleName != "原始规则%甲" || row.Rule == nil || row.Rule.Name != row.RuleName || row.Revision != set.Revision {
			t.Fatal("current rule replaced history", row)
		}
	}
	one, err := m.store.AutomationRecords(ctx, 5, 1, 0, 0, automation.RecordFilter{TicketNo: first.TicketNo, RuleName: "原始", State: "applied"})
	if err != nil || len(one.Items) != 1 || one.Items[0].TicketID != first.ID {
		t.Fatal(one, err)
	}
	other, err := m.store.AutomationRecords(ctx, 9, 1, 0, 0, filter)
	if err != nil || len(other.Items) != 0 {
		t.Fatal("other organization records leaked", other)
	}
	if _, err = m.store.AutomationRecords(ctx, 1, 1, 0, 0); !errors.Is(err, ticket.ErrActionForbidden) {
		t.Fatal("requester allowed", err)
	}
	if _, err = m.store.AutomationRecords(ctx, 5, 1001, 0, 0); err == nil {
		t.Fatal("unbounded page accepted")
	}
	if _, err = m.store.AutomationRecords(ctx, 5, 1, 0, 0, automation.RecordFilter{State: "running"}); err == nil {
		t.Fatal("unknown state accepted")
	}
	server := httptest.NewServer(httpapi.NewWithOptions(m.service, m.store, nil, httpapi.Options{AutomationRecords: m.store}))
	defer server.Close()
	for _, token := range []string{"local-supervisor", "local-other-admin", "local-alice"} {
		query := url.Values{"state": {"skipped"}, "ticket_no": {stale.Ticket.TicketNo}}
		req, _ := http.NewRequest("GET", server.URL+"/api/v1/automation/records?"+query.Encode(), nil)
		req.Header.Set("Authorization", "Bearer "+token)
		res, e := http.DefaultClient.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		var page automation.RecordPage
		json.NewDecoder(res.Body).Decode(&page)
		res.Body.Close()
		if token == "local-alice" {
			if res.StatusCode != 403 {
				t.Fatal("requester records API", res.StatusCode)
			}
		} else if res.StatusCode != 200 || (token == "local-supervisor" && len(page.Items) != 1) || (token == "local-other-admin" && len(page.Items) != 0) {
			t.Fatal("record API filtering or scope", token, res.StatusCode, page)
		}
	}
	for _, query := range []string{"state=running", "state=applied&state=skipped", "rule_name=%ZZ"} {
		req, _ := http.NewRequest("GET", server.URL+"/api/v1/automation/records?"+query, nil)
		req.Header.Set("Authorization", "Bearer local-supervisor")
		res, e := http.DefaultClient.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		res.Body.Close()
		if res.StatusCode < 400 || res.StatusCode >= 500 {
			t.Fatal("invalid filter not rejected", query, res.StatusCode)
		}
	}
	m6evidence(t, m, "frozen-record-filters", map[string]any{"page1": page1, "page2": page2, "exact_ticket": one, "old_name_count": 28, "foreign_records": 0, "skipped_ticket": stale.Ticket.TicketNo})
}

func TestFinalPolishDefaultDemoNotifyDoesNotCompeteWithStart(t *testing.T) {
	m := productSetup(t)
	data, err := os.ReadFile("../../configs/automation.example.json")
	if err != nil {
		t.Fatal(err)
	}
	var input automation.SaveRequest
	if err = json.Unmarshal(data, &input); err != nil {
		t.Fatal(err)
	}
	set, err := m.store.SaveAutomation(context.Background(), 5, input)
	if err != nil {
		t.Fatal(err)
	}
	r := request("polish-demo-claim")
	r.Category = ticket.CategoryAccount
	made := m.create(t, 1, r)
	if _, err = m.service.Claim(context.Background(), 3, ticket.ActionRequest{TicketID: made.Ticket.ID, ExpectedVersion: 1}); err != nil {
		t.Fatal(err)
	}
	h := m6history(t, m, made.Ticket.ID)
	receipt, err := m6execute(t, m, h, set, nil)
	if err != nil || receipt.EffectKind != "notification" || receipt.OutputVersion != 0 {
		t.Fatal(receipt, err)
	}
	detail, err := m.service.Detail(context.Background(), 3, made.Ticket.ID)
	if err != nil || detail.Ticket.Version != 2 || len(detail.History) != 2 || len(detail.Comments) != 0 {
		t.Fatal("notify changed version", detail, err)
	}
	started, err := m.service.Start(context.Background(), 3, ticket.ActionRequest{TicketID: made.Ticket.ID, ExpectedVersion: 2})
	if err != nil || started.Ticket.Version != 3 {
		t.Fatal(started, err)
	}
	if notificationCount(t, m, made.Ticket.ID) != 1 {
		t.Fatal("notification missing")
	}
	m6evidence(t, m, "demo-notify-start", map[string]any{"notify_receipt": receipt, "before_start": detail, "after_start": started})
}
