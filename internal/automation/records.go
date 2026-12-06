package automation

import (
	"ticketpulse/internal/ticket"
	"time"
	"unicode/utf8"
)

type RecordFilter struct {
	RuleName string
	TicketNo string
	State    string
}

func (f RecordFilter) Validate() error {
	if !utf8.ValidString(f.RuleName) || len(f.RuleName) > 200 || !utf8.ValidString(f.TicketNo) || len(f.TicketNo) > 64 || (f.State != "" && f.State != "applied" && f.State != "skipped") {
		return ticket.Invalid("执行记录名称、工单号或状态筛选无效")
	}
	return nil
}

type Record struct {
	Receipt
	RuleName    string       `json:"rule_name"`
	TicketNo    string       `json:"ticket_no"`
	TriggeredAt time.Time    `json:"triggered_at"`
	CompletedAt time.Time    `json:"completed_at"`
	Path        []RecordStep `json:"path"`
	Rule        *Rule        `json:"rule,omitempty"` // original frozen configuration, not today's rule
}
type RecordStep struct {
	RuleID   int64  `json:"rule_id"`
	TicketID int64  `json:"ticket_id"`
	RuleName string `json:"rule_name"`
}
type RecordPage struct {
	Items   []Record `json:"items"`
	HasMore bool     `json:"has_more"`
	Page    int      `json:"page"`
}
