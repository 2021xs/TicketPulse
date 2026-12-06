package mysqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/ticket"
)

func (s *Store) AutomationRecords(ctx context.Context, userID int64, page int, ruleID, ticketID int64, filters ...automation.RecordFilter) (automation.RecordPage, error) {
	out := automation.RecordPage{Items: []automation.Record{}, Page: page}
	if page < 1 || page > 1000 || ruleID < 0 || ticketID < 0 {
		return out, ticket.Invalid("执行记录筛选无效")
	}
	filter := automation.RecordFilter{}
	if len(filters) > 1 {
		return out, ticket.Invalid("执行记录筛选无效")
	}
	if len(filters) == 1 {
		filter = filters[0]
	}
	if err := filter.Validate(); err != nil {
		return out, err
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	u, err := loadUser(ctx, tx, userID, false)
	if err != nil {
		return out, err
	}
	if !u.IsManager() {
		return out, ticket.ErrActionForbidden
	}
	query := `SELECT r.result,r.created_at,h.occurred_at,h.causality,t.ticket_no,s.config,s.config_sha256
 FROM auto_event_receipts r JOIN tickets t ON t.organization_id=r.organization_id AND t.id=r.ticket_id
 JOIN ticket_histories h ON h.organization_id=r.organization_id AND h.ticket_id=r.ticket_id AND h.version=r.input_version
 JOIN auto_rule_sets s ON s.organization_id=r.organization_id AND s.revision=CAST(r.result->>'$.rule_set_revision' AS UNSIGNED)`
	if filter.RuleName != "" {
		// Lateral expansion stays tied to this receipt's frozen revision and
		// winning rule. Rule IDs are unique within each validated frozen set.
		query += ` JOIN JSON_TABLE(s.config,'$.rules[*]' COLUMNS(rule_id BIGINT PATH '$.id',rule_name VARCHAR(200) PATH '$.name')) frozen ON frozen.rule_id=CAST(r.result->>'$.rule_id' AS UNSIGNED)`
	}
	query += ` WHERE r.organization_id=? AND (?=0 OR r.ticket_id=?) AND (?=0 OR CAST(r.result->>'$.rule_id' AS UNSIGNED)=?)`
	args := []any{u.OrganizationID, ticketID, ticketID, ruleID, ruleID}
	if filter.RuleName != "" {
		query += ` AND LOCATE(?,frozen.rule_name)>0`
		args = append(args, filter.RuleName)
	}
	if filter.TicketNo != "" {
		query += " AND t.ticket_no=?"
		args = append(args, filter.TicketNo)
	}
	if filter.State != "" {
		query += " AND r.result->>'$.state'=?"
		args = append(args, filter.State)
	}
	query += " ORDER BY r.created_at DESC,r.ticket_id DESC,r.input_version DESC LIMIT 26 OFFSET ?"
	args = append(args, (page-1)*25)
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var r automation.Record
		var raw, cause, config []byte
		var hash string
		if err = rows.Scan(&raw, &r.CompletedAt, &r.TriggeredAt, &cause, &r.TicketNo, &config, &hash); err != nil {
			return out, err
		}
		if err = json.Unmarshal(raw, &r.Receipt); err != nil {
			return out, err
		}
		if r.InputCause == nil && len(cause) > 0 {
			if err = json.Unmarshal(cause, &r.InputCause); err != nil {
				return out, err
			}
		}
		var set automation.RuleSet
		if err = json.Unmarshal(config, &set); err != nil {
			return out, err
		}
		if automation.Hash(set) != hash {
			return out, ticket.Invalid("冻结规则摘要不一致")
		}
		names := map[int64]string{}
		for _, rule := range set.Rules {
			names[rule.ID] = rule.Name
			if rule.ID == r.RuleID {
				copy := rule
				r.Rule = &copy
			}
		}
		r.RuleName = names[r.RuleID]
		r.Path = []automation.RecordStep{}
		if r.InputCause != nil {
			for _, step := range r.InputCause.Path {
				r.Path = append(r.Path, automation.RecordStep{RuleID: step.RuleID, TicketID: step.TicketID, RuleName: names[step.RuleID]})
			}
		}
		out.Items = append(out.Items, r)
	}
	if err = rows.Err(); err != nil {
		return out, err
	}
	if err = rows.Close(); err != nil {
		return out, err
	}
	if len(out.Items) > 25 {
		out.HasMore = true
		out.Items = out.Items[:25]
	}
	return out, tx.Commit()
}
