// Package automation implements finite ECA matching; durable effects live in mysqlstore.
package automation

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"ticketpulse/internal/causal"
	"ticketpulse/internal/ticket"
	"unicode/utf8"
)

const MaxRules = 32

type Condition struct {
	AssigneeID int64  `json:"assignee_id,omitempty"`
	Status     string `json:"status,omitempty"`
	Priority   string `json:"priority,omitempty"`
	Category   string `json:"category,omitempty"`
	TeamID     int64  `json:"team_id,omitempty"`
	Unassigned bool   `json:"unassigned,omitempty"`
}
type Action struct {
	Kind       string `json:"kind"`
	AssigneeID int64  `json:"assignee_id,omitempty"`
	Content    string `json:"content,omitempty"`
	Weight     int64  `json:"weight"`
	Recipient  string `json:"recipient,omitempty"`
	Title      string `json:"title,omitempty"`
}
type Rule struct {
	ID          int64     `json:"id"`
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	Priority    int       `json:"priority"`
	Enabled     bool      `json:"enabled"`
	Generation  int64     `json:"generation"`
	OperatorID  int64     `json:"operator_id"`
	Trigger     string    `json:"trigger"`
	Condition   Condition `json:"condition"`
	Action      Action    `json:"action"`
}
type RuleSet struct {
	OrganizationID int64  `json:"organization_id"`
	Revision       int64  `json:"revision"`
	Semantics      int    `json:"semantics"`
	Rules          []Rule `json:"rules"`
}
type Catalog struct {
	LegacyThrough   int64           `json:"legacy_through"`
	OrganizationID  int64           `json:"organization_id"`
	Dataset         string          `json:"dataset"`
	Revision        int64           `json:"revision"`
	Enabled         bool            `json:"enabled"`
	Generations     map[int64]int64 `json:"generations"`
	DisabledThrough int64           `json:"disabled_through"`
}
type SaveRequest struct {
	ExpectedRevision int64  `json:"expected_revision"`
	Enabled          bool   `json:"enabled"`
	Rules            []Rule `json:"rules"`
}
type Selection struct {
	Matches []int64 `json:"matches"`
	Rule    *Rule   `json:"rule,omitempty"`
	Reason  string  `json:"reason,omitempty"`
}
type Receipt struct {
	OrganizationID int64         `json:"organization_id"`
	TicketID       int64         `json:"ticket_id"`
	InputVersion   int64         `json:"input_version"`
	InputHash      string        `json:"input_hash"`
	Revision       int64         `json:"rule_set_revision"`
	ExecutionID    string        `json:"execution_id,omitempty"`
	RuleID         int64         `json:"rule_id,omitempty"`
	State          string        `json:"state"`
	Reason         string        `json:"reason,omitempty"`
	Matches        []int64       `json:"matches"`
	OutputVersion  int64         `json:"output_version,omitempty"`
	EffectKind     string        `json:"effect_kind,omitempty"`
	InputCause     *causal.Cause `json:"input_causality,omitempty"`
}

func (s RuleSet) Validate() error {
	if s.OrganizationID <= 0 || s.Revision < 1 || (s.Semantics != 1 && s.Semantics != 2) || len(s.Rules) > MaxRules {
		return ticket.Invalid("自动化规则集合无效")
	}
	seen := map[int64]bool{}
	for _, r := range s.Rules {
		if r.ID < 1 || seen[r.ID] || len(r.Name) > 200 || strings.TrimSpace(r.Name) == "" || !utf8.ValidString(r.Name) || r.OperatorID < 1 || r.Generation < 1 || r.Priority < 0 || r.Priority > 1000 {
			return ticket.Invalid("规则身份、名称、优先级或代次无效")
		}
		seen[r.ID] = true
		if !utf8.ValidString(r.Description) || utf8.RuneCountInString(r.Description) > 1000 || (s.Semantics == 1 && (r.Description != "" || r.Action.Recipient != "" || r.Action.Title != "")) {
			return ticket.Invalid("规则描述或解释器版本无效")
		}
		switch r.Trigger {
		case "created", "assignee_changed", "commented":
		case "awaiting_confirmation", "reopened", "closed":
			if s.Semantics != 2 {
				return ticket.Invalid("旧解释器不支持状态触发器")
			}
		default:
			return ticket.Invalid("不支持的自动化触发器")
		}
		c := r.Condition
		if c.AssigneeID < 0 || c.TeamID < 0 || (c.Status != "" && c.Status != "pending" && c.Status != "in_progress" && c.Status != "awaiting_confirmation" && c.Status != "closed") || (c.Priority != "" && c.Priority != "low" && c.Priority != "medium" && c.Priority != "high" && c.Priority != "urgent") || (c.Category != "" && c.Category != "network" && c.Category != "account" && c.Category != "device" && c.Category != "software" && c.Category != "other") {
			return ticket.Invalid("不支持的自动化条件")
		}
		if r.Action.Weight < 1 || r.Action.Weight > 100 {
			return ticket.Invalid("动作权重必须为1到100")
		}
		if r.Action.Kind != "notify" && (r.Action.Recipient != "" || r.Action.Title != "") {
			return ticket.Invalid("非通知动作不能配置通知字段")
		}
		switch r.Action.Kind {
		case "assign":
			if r.Action.AssigneeID < 1 || r.Action.Content != "" {
				return ticket.Invalid("分配动作目标无效")
			}
		case "comment":
			if r.Action.AssigneeID != 0 || !utf8.ValidString(r.Action.Content) || strings.TrimSpace(r.Action.Content) == "" || utf8.RuneCountInString(r.Action.Content) > 2000 {
				return ticket.Invalid("自动评论必须为1到2000字")
			}
		case "notify":
			if s.Semantics != 2 || r.Action.AssigneeID != 0 || (r.Action.Recipient != "creator" && r.Action.Recipient != "assignee") || ValidateTemplate(r.Action.Title, 200) != nil || ValidateTemplate(r.Action.Content, 2000) != nil {
				return ticket.Invalid("通知接收人、标题或正文无效；仅支持白名单工单变量")
			}
		default:
			return ticket.Invalid("不支持的自动化动作")
		}
	}
	return nil
}
func (s RuleSet) Select(h ticket.History) Selection {
	var matches []Rule
	for _, r := range s.Rules {
		if r.Enabled && trigger(r.Trigger, h) && condition(r.Condition, h.After) {
			matches = append(matches, r)
		}
	}
	sort.Slice(matches, func(i, j int) bool {
		if matches[i].Priority == matches[j].Priority {
			return matches[i].ID < matches[j].ID
		}
		return matches[i].Priority > matches[j].Priority
	})
	out := Selection{Matches: []int64{}}
	for _, r := range matches {
		out.Matches = append(out.Matches, r.ID)
	}
	if len(matches) == 0 {
		return out
	}
	if len(matches) > 1 && matches[0].Priority == matches[1].Priority {
		out.Reason = "priority_tie"
		return out
	}
	winner := matches[0]
	out.Rule = &winner
	return out
}
func trigger(kind string, h ticket.History) bool {
	switch kind {
	case "created":
		return h.Action == ticket.ActionCreated && h.Before == nil
	case "commented":
		return h.Action == ticket.ActionCommented
	case "assignee_changed":
		if h.Before == nil {
			return false
		}
		a, b := h.Before.AssigneeID, h.After.AssigneeID
		return (a == nil) != (b == nil) || (a != nil && b != nil && *a != *b)
	case "awaiting_confirmation", "closed":
		return h.Before != nil && h.Before.Status != h.After.Status && h.After.Status == kind
	case "reopened":
		return h.Before != nil && h.Before.Status != h.After.Status && (h.Action == ticket.ActionReopened || h.Action == ticket.ActionReopenedRequeued || h.Action == ticket.ActionManagementReopened)
	}
	return false
}
func condition(c Condition, s ticket.State) bool {
	return (c.Status == "" || c.Status == s.Status) && (c.Priority == "" || c.Priority == s.Priority) && (c.Category == "" || c.Category == s.Category) && (c.TeamID == 0 || c.TeamID == s.CurrentTeamID) && (!c.Unassigned || s.AssigneeID == nil) && (c.AssigneeID == 0 || (s.AssigneeID != nil && *s.AssigneeID == c.AssigneeID))
}
func Hash(v any) string {
	b, _ := json.Marshal(v)
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}
func (c Catalog) Allows(r Rule, revision int64) bool {
	return c.Enabled && revision > c.DisabledThrough && c.Generations[r.ID] == r.Generation
}
func InputHash(dataset string, org int64, h ticket.History) string {
	return Hash(struct {
		Dataset string
		Org     int64
		History ticket.History
	}{dataset, org, h})
}
func VerifyReceipt(r Receipt, hash string) error {
	if r.InputHash != hash {
		return fmt.Errorf("AUTO_INPUT_IDENTITY_CONFLICT")
	}
	return nil
}
