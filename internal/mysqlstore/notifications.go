package mysqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	assets "ticketpulse/db"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/projection"
	"ticketpulse/internal/ticket"
)

func (s *Store) NotificationsInstalled() bool { return s.notificationsReady.Load() }

func (s *Store) DetectNotifications(ctx context.Context) error {
	var tables, installed int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='notifications'").Scan(&tables); err != nil {
		return err
	}
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM sync_projection_control_log WHERE operation='install_notifications'").Scan(&installed); err != nil {
		return err
	}
	if tables == 0 && installed == 0 {
		return nil
	}
	if tables != 1 || installed != 1 {
		return fmt.Errorf("notification migration or provenance missing")
	}
	s.notificationsReady.Store(true)
	return nil
}

// Explicit installation keeps the existing maintenance freeze, without rewriting old sets.
func (s *Store) InstallNotifications(ctx context.Context) error {
	if !s.AutomationInstalled() {
		return fmt.Errorf("notifications require installed M6")
	}
	if err := s.DetectNotifications(ctx); err != nil {
		return err
	}
	if s.NotificationsInstalled() {
		return nil
	}
	gate, err := projection.ReadGate(ctx, s.db)
	if err != nil {
		return err
	}
	if gate.State == "OPEN" {
		gate, err = projection.Freeze(ctx, s.db, "M6 notification schema installation")
		if err != nil {
			return err
		}
	}
	if gate.State != "FROZEN" {
		return fmt.Errorf("notification migration requires durable freeze")
	}
	for _, q := range strings.Split(assets.NotificationsMigration, ";") {
		if strings.TrimSpace(q) != "" {
			if _, err = s.db.ExecContext(ctx, q); err != nil {
				return err
			}
		}
	}
	if _, err = s.db.ExecContext(ctx, "INSERT INTO sync_projection_control_log(operation,reference_id,details,occurred_at) VALUES('install_notifications','017_notifications',JSON_OBJECT('schema',17),UTC_TIMESTAMP(6))"); err != nil {
		return err
	}
	return s.DetectNotifications(ctx)
}

func (s *Store) autoNotify(ctx context.Context, tx *sql.Tx, t ticket.Ticket, rule automation.Rule, r automation.Receipt) (string, error) {
	if !s.NotificationsInstalled() {
		return "", fmt.Errorf("notification migration unavailable")
	}
	recipient := t.CreatorID
	if rule.Action.Recipient == "assignee" {
		if t.AssigneeID == nil {
			return "recipient_missing", nil
		}
		recipient = *t.AssigneeID
	}
	u, err := loadUser(ctx, tx, recipient, true)
	if errors.Is(err, ticket.ErrUnauthenticated) {
		return "recipient_unavailable", nil
	}
	if err != nil {
		return "", err
	}
	if u.OrganizationID != t.OrganizationID {
		return "recipient_unavailable", nil
	}
	allowed, err := canView(ctx, tx, u, t, true)
	if err != nil {
		return "", err
	}
	if !allowed {
		return "recipient_forbidden", nil
	}
	title, err := automation.RenderNotification(rule.Action.Title, t, 200)
	if err != nil {
		return "notification_content_invalid", nil
	}
	body, err := automation.RenderNotification(rule.Action.Content, t, 2000)
	if err != nil {
		return "notification_content_invalid", nil
	}
	cause, err := json.Marshal(r.InputCause)
	if err != nil {
		return "", err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO notifications(organization_id,recipient_id,ticket_id,title,body,rule_id,rule_set_revision,input_version,execution_id,input_causality,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,UTC_TIMESTAMP(6))", t.OrganizationID, recipient, t.ID, title, body, rule.ID, r.Revision, t.Version, r.ExecutionID, cause)
	return "", err
}

func (s *Store) Notifications(ctx context.Context, userID, before int64) (ticket.NotificationPage, error) {
	out := ticket.NotificationPage{Items: []ticket.Notification{}}
	if before < 0 {
		return out, ticket.Invalid("通知游标无效")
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
	if err = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM notifications WHERE organization_id=? AND recipient_id=? AND read_at IS NULL", u.OrganizationID, u.ID).Scan(&out.Unread); err != nil {
		return out, err
	}
	// Evaluate current visibility in the same snapshot as message content and current identity.
	visibility := "(t.creator_id=? OR ? OR (?='agent' AND EXISTS(SELECT 1 FROM team_members m JOIN teams tm ON tm.organization_id=m.organization_id AND tm.id=m.team_id WHERE m.organization_id=t.organization_id AND m.team_id=t.current_team_id AND m.user_id=? AND m.active=TRUE AND tm.active=TRUE)))"
	rows, err := tx.QueryContext(ctx, "SELECT n.id,n.ticket_id,n.title,n.body,n.created_at,n.read_at,"+visibility+" FROM notifications n JOIN tickets t ON t.organization_id=n.organization_id AND t.id=n.ticket_id WHERE n.organization_id=? AND n.recipient_id=? AND (?=0 OR n.id<?) ORDER BY n.id DESC LIMIT 26", u.ID, u.IsManager(), u.Role, u.ID, u.OrganizationID, u.ID, before, before)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var n ticket.Notification
		if err = rows.Scan(&n.ID, &n.TicketID, &n.Title, &n.Body, &n.CreatedAt, &n.ReadAt, &n.Accessible); err != nil {
			return out, err
		}
		if !n.Accessible {
			n.TicketID = 0
			n.Title = "关联工单当前不可访问"
			n.Body = ""
		}
		out.Items = append(out.Items, n)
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
		out.NextBefore = out.Items[24].ID
	}
	return out, tx.Commit()
}

func (s *Store) ReadNotifications(ctx context.Context, userID, id int64, all bool) error {
	if (!all && id < 1) || (all && id != 0) {
		return ticket.Invalid("已读请求无效")
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	u, err := loadUser(ctx, tx, userID, true)
	if err != nil {
		return err
	}
	if !all {
		var found int64
		err = tx.QueryRowContext(ctx, "SELECT id FROM notifications WHERE organization_id=? AND recipient_id=? AND id=? FOR UPDATE", u.OrganizationID, u.ID, id).Scan(&found)
		if errors.Is(err, sql.ErrNoRows) {
			return ticket.ErrForbidden
		}
		if err != nil {
			return err
		}
	}
	query := "UPDATE notifications SET read_at=COALESCE(read_at,UTC_TIMESTAMP(6)) WHERE organization_id=? AND recipient_id=? AND read_at IS NULL"
	args := []any{u.OrganizationID, u.ID}
	if !all {
		query += " AND id=?"
		args = append(args, id)
	}
	if _, err = tx.ExecContext(ctx, query, args...); err != nil {
		return err
	}
	return tx.Commit()
}
