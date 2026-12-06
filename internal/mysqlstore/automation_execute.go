package mysqlstore

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/go-sql-driver/mysql"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/causal"
	"ticketpulse/internal/ticket"
	"time"
)

type AutoHooks struct {
	AfterFastRead func() error
	BeforeCommit  func() error
	AfterCommit   func() error
	BeforeReceipt func() error
}

func (s *Store) AutomationReceipt(ctx context.Context, org, id, version int64) (*automation.Receipt, error) {
	var raw []byte
	err := s.db.QueryRowContext(ctx, "SELECT result FROM auto_event_receipts WHERE organization_id=? AND ticket_id=? AND input_version=?", org, id, version).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var r automation.Receipt
	if err = json.Unmarshal(raw, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

// ExecuteAutomation has no RPC, Kafka or limiter waits inside the transaction.
func (s *Store) ExecuteAutomation(ctx context.Context, dataset string, org int64, h ticket.History, set automation.RuleSet, selected automation.Selection, depth, maxBytes int, hooks *AutoHooks) (automation.Receipt, error) {
	if err := set.Validate(); err != nil {
		return automation.Receipt{}, err
	}
	hash := automation.InputHash(dataset, org, h)
	r := automation.Receipt{OrganizationID: org, TicketID: h.TicketID, InputVersion: h.Version, InputHash: hash, Revision: set.Revision, Matches: selected.Matches, State: "skipped", InputCause: h.Cause}
	if old, err := s.AutomationReceipt(ctx, org, h.TicketID, h.Version); err != nil {
		return r, err
	} else if old != nil {
		return *old, automation.VerifyReceipt(*old, hash)
	}
	if h.Cause == nil || h.Cause.RuleSetRevision != set.Revision || set.OrganizationID != org {
		return r, causal.ErrInvalid
	}
	if hooks != nil && hooks.AfterFastRead != nil {
		if err := hooks.AfterFastRead(); err != nil {
			return r, err
		}
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return r, err
	}
	defer tx.Rollback()
	if err = s.acquireBusinessWrite(ctx, tx); err != nil {
		return r, err
	}
	live, err := readCatalog(ctx, tx, org, true)
	if err != nil {
		return r, err
	}
	if live.Dataset != dataset {
		return r, fmt.Errorf("AUTO_DATASET_CHANGED")
	}
	if selected.Rule == nil {
		r.Reason = selected.Reason
	} else {
		rule := *selected.Rule
		r.RuleID = rule.ID
		r.ExecutionID = causal.Execution(dataset, org, h.TicketID, h.Version, rule.ID)
		cause, nextErr := causal.Next(*h.Cause, rule.ID, h.TicketID, r.ExecutionID, depth, maxBytes)
		if nextErr != nil {
			r.Reason = nextErr.Error()
		} else if !live.Allows(rule, set.Revision) {
			r.Reason = "rule_cancelled"
		} else {
			operator, loadErr := loadUser(ctx, tx, rule.OperatorID, true)
			if loadErr != nil && !errors.Is(loadErr, ticket.ErrUnauthenticated) {
				return r, loadErr
			}
			if loadErr != nil || operator.OrganizationID != org || !operator.IsManager() {
				r.Reason = "operator_unavailable"
			} else {
				before, err := loadTicket(ctx, tx, org, h.TicketID, true)
				if err != nil {
					return r, err
				}
				if before.Version != h.Version {
					r.Reason = "stale_input"
				} else if rule.Action.Kind == "notify" {
					r.Reason, err = s.autoNotify(ctx, tx, before, rule, r)
					if err != nil {
						tx.Rollback()
						var duplicate *mysql.MySQLError
						if errors.As(err, &duplicate) && duplicate.Number == 1062 {
							return s.resolveAuto(ctx, r)
						}
						return r, err
					}
					if r.Reason == "" {
						r.State = "applied"
						r.EffectKind = "notification"
					}
				} else {
					after, comment, reason, err := s.autoChange(ctx, tx, before, operator, rule)
					if err != nil {
						return r, err
					}
					r.Reason = reason
					if reason == "" {
						at := time.Now().UTC().Truncate(time.Microsecond)
						if !at.After(before.UpdatedAt) {
							at = before.UpdatedAt.Add(time.Microsecond)
						}
						after.UpdatedAt = at
						result, err := tx.ExecContext(ctx, "UPDATE tickets SET assignee_id=?,version=?,updated_at=? WHERE organization_id=? AND id=? AND version=?", after.AssigneeID, after.Version, at, org, after.ID, before.Version)
						if err != nil {
							return r, err
						}
						n, err := result.RowsAffected()
						if err != nil || n != 1 {
							return r, fmt.Errorf("AUTO_VERSION_UPDATE_CONFLICT")
						}
						action := ticket.ActionAssigneeTransferred
						var commentID *int64
						if comment != "" {
							action = ticket.ActionCommented
							result, err = tx.ExecContext(ctx, "INSERT INTO ticket_comments(organization_id,ticket_id,author_id,content,version,created_at) VALUES(?,?,?,?,?,?)", org, after.ID, operator.ID, comment, after.Version, at)
							if err != nil {
								return r, err
							}
							id, err := result.LastInsertId()
							if err != nil {
								return r, err
							}
							commentID = &id
						}
						state := before.State()
						why := fmt.Sprintf("自动化规则 %d：%s", rule.ID, rule.Name)
						if err = insertActionHistoryCause(ctx, tx, operator.ID, action, &state, after, &why, commentID, &cause); err != nil {
							return r, err
						}
						r.State = "applied"
						r.OutputVersion = after.Version
						r.EffectKind = "ticket_update"
					}
				}
			}
		}
	}
	if hooks != nil && hooks.BeforeReceipt != nil {
		if err = hooks.BeforeReceipt(); err != nil {
			return r, err
		}
	}
	raw, _ := json.Marshal(r)
	_, err = tx.ExecContext(ctx, "INSERT INTO auto_event_receipts(organization_id,ticket_id,input_version,input_sha256,result,created_at) VALUES(?,?,?,?,?,UTC_TIMESTAMP(6))", org, h.TicketID, h.Version, hash, raw)
	if err != nil {
		tx.Rollback()
		var duplicate *mysql.MySQLError
		if errors.As(err, &duplicate) && duplicate.Number == 1062 {
			return s.resolveAuto(ctx, r)
		}
		return r, err
	}
	if hooks != nil && hooks.BeforeCommit != nil {
		if err = hooks.BeforeCommit(); err != nil {
			return r, err
		}
	}
	if err = tx.Commit(); err != nil {
		return s.resolveAuto(ctx, r)
	}
	if hooks != nil && hooks.AfterCommit != nil {
		if err = hooks.AfterCommit(); err != nil {
			return r, err
		}
	}
	return r, nil
}
func (s *Store) resolveAuto(ctx context.Context, r automation.Receipt) (automation.Receipt, error) {
	old, err := s.AutomationReceipt(ctx, r.OrganizationID, r.TicketID, r.InputVersion)
	if err != nil {
		return r, err
	}
	if old == nil {
		return r, fmt.Errorf("AUTO_COMMIT_RESULT_UNKNOWN")
	}
	return *old, automation.VerifyReceipt(*old, r.InputHash)
}
func (s *Store) autoChange(ctx context.Context, tx *sql.Tx, before ticket.Ticket, u ticket.User, r automation.Rule) (ticket.Ticket, string, string, error) {
	if r.Action.Kind == "comment" {
		if err := (ticket.CommentRequest{ActionRequest: ticket.ActionRequest{TicketID: before.ID, ExpectedVersion: before.Version}, Content: r.Action.Content}).Validate(); err != nil {
			return before, "", "action_invalid", nil
		}
		before.Version++
		return before, r.Action.Content, "", nil
	}
	request := ticket.TransferRequest{ActionRequest: ticket.ActionRequest{TicketID: before.ID, ExpectedVersion: before.Version}, AssigneeID: r.Action.AssigneeID}
	after, err := before.Transfer(u, request)
	if err != nil {
		var business *ticket.Error
		if errors.As(err, &business) {
			return before, "", business.Code, nil
		}
		return before, "", "", err
	}
	active, err := activeTeam(ctx, tx, before.OrganizationID, before.CurrentTeamID)
	if err != nil {
		return before, "", "", err
	}
	if !active {
		return before, "", "TEAM_UNAVAILABLE", nil
	}
	if err = requireAgentInTeam(ctx, tx, before.OrganizationID, before.CurrentTeamID, r.Action.AssigneeID); err != nil {
		if errors.Is(err, ticket.ErrAssigneeUnavailable) {
			return before, "", "INVALID_ASSIGNEE", nil
		}
		return before, "", "", err
	}
	return after, "", "", nil
}
func (s *Store) AutomationIsolate(ctx context.Context, topicID string, partition int32, offset int64, reason string, payload []byte) error {
	if topicID == "" || partition < 0 || offset < 0 {
		return fmt.Errorf("invalid isolation identity")
	}
	if len(payload) > 512<<10 {
		return fmt.Errorf("isolated message exceeds bound")
	}
	if len(reason) > 64 {
		reason = "invalid_input"
	}
	_, err := s.db.ExecContext(ctx, "INSERT INTO auto_isolations(topic_id,partition_id,record_offset,reason,payload,created_at) VALUES(?,?,?,?,?,UTC_TIMESTAMP(6))", topicID, partition, offset, reason, payload)
	var duplicate *mysql.MySQLError
	if !errors.As(err, &duplicate) || duplicate.Number != 1062 {
		return err
	}
	old, readErr := s.AutomationIsolation(ctx, topicID, partition, offset)
	if readErr != nil {
		return readErr
	}
	if !bytes.Equal(old.Payload, payload) {
		return fmt.Errorf("AUTO_ISOLATION_IDENTITY_CONFLICT")
	}
	return nil
}

type AutoIsolation struct {
	TopicID   string    `json:"topic_id"`
	Partition int32     `json:"partition"`
	Offset    int64     `json:"offset"`
	Reason    string    `json:"reason"`
	CreatedAt time.Time `json:"created_at"`
	Payload   []byte    `json:"-"`
}

func (s *Store) AutomationIsolation(ctx context.Context, topicID string, partition int32, offset int64) (AutoIsolation, error) {
	r := AutoIsolation{TopicID: topicID, Partition: partition, Offset: offset}
	err := s.db.QueryRowContext(ctx, "SELECT reason,payload,created_at FROM auto_isolations WHERE topic_id=? AND partition_id=? AND record_offset=?", topicID, partition, offset).Scan(&r.Reason, &r.Payload, &r.CreatedAt)
	return r, err
}
