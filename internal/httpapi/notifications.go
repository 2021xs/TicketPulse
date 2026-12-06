package httpapi

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/ticket"
)

type NotificationService interface {
	Notifications(context.Context, int64, int64) (ticket.NotificationPage, error)
	ReadNotifications(context.Context, int64, int64, bool) error
}
type AutomationRecordService interface {
	AutomationRecords(context.Context, int64, int, int64, int64, ...automation.RecordFilter) (automation.RecordPage, error)
}

func queryID(r *http.Request, key string) (int64, error) {
	text := r.URL.Query().Get(key)
	if text == "" {
		return 0, nil
	}
	id, err := strconv.ParseInt(text, 10, 64)
	if err != nil || id < 0 {
		return 0, ticket.Invalid("筛选参数无效")
	}
	return id, nil
}
func (a *API) notifications(w http.ResponseWriter, r *http.Request) {
	user, err := a.user(r)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	before, err := queryID(r, "before")
	if err != nil {
		a.fail(w, r, err)
		return
	}
	result, err := a.options.Notifications.Notifications(r.Context(), user, before)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	respond(w, http.StatusOK, result)
}
func (a *API) readNotifications(w http.ResponseWriter, r *http.Request) {
	user, err := a.user(r)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	var input struct {
		ID  int64 `json:"id"`
		All bool  `json:"all"`
	}
	if !a.decodeRequest(w, r, &input, "id 或 all") {
		return
	}
	if err = a.options.Notifications.ReadNotifications(r.Context(), user, input.ID, input.All); err != nil {
		a.fail(w, r, err)
		return
	}
	respond(w, http.StatusOK, map[string]bool{"read": true})
}
func (a *API) automationRecords(w http.ResponseWriter, r *http.Request) {
	user, err := a.user(r)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	values, parseErr := url.ParseQuery(r.URL.RawQuery)
	if parseErr != nil {
		a.fail(w, r, ticket.Invalid("执行记录查询参数无效"))
		return
	}
	for key, entries := range values {
		if (key != "page" && key != "rule_id" && key != "ticket_id" && key != "rule_name" && key != "ticket_no" && key != "state") || len(entries) != 1 {
			a.fail(w, r, ticket.Invalid("执行记录只允许有界单值筛选参数"))
			return
		}
	}
	page, err := queryID(r, "page")
	if err != nil {
		a.fail(w, r, err)
		return
	}
	if page == 0 {
		page = 1
	}
	rule, err := queryID(r, "rule_id")
	if err != nil {
		a.fail(w, r, err)
		return
	}
	id, err := queryID(r, "ticket_id")
	if err != nil {
		a.fail(w, r, err)
		return
	}
	filter := automation.RecordFilter{RuleName: values.Get("rule_name"), TicketNo: values.Get("ticket_no"), State: values.Get("state")}
	result, err := a.options.AutomationRecords.AutomationRecords(r.Context(), user, int(page), rule, id, filter)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	respond(w, http.StatusOK, result)
}
