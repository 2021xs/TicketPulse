package mysqlstore

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	assets "ticketpulse/db"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/causal"
	"ticketpulse/internal/projection"
	"ticketpulse/internal/ticket"
)

// InstallAutomation is explicit and never initializes or rewrites business data.
func (s *Store) InstallAutomation(ctx context.Context) error {
	var installed int
	err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM sync_projection_control_log WHERE operation='install_automation'").Scan(&installed)
	if err != nil && !projection.MissingTable(err) {
		return err
	}
	if installed > 0 {
		return s.DetectAutomation(ctx)
	}
	var originColumn int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='ticket_histories' AND column_name='origin'").Scan(&originColumn); err != nil {
		return err
	}
	if originColumn > 0 {
		var causalHistory bool
		if err := s.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM ticket_histories WHERE origin IN ('user','auto') LIMIT 1)").Scan(&causalHistory); err != nil {
			return err
		}
		if causalHistory {
			return fmt.Errorf("causal History exists without installation provenance; restore metadata instead of reinstalling")
		}
	}
	gate, gateErr := projection.ReadGate(ctx, s.db)
	if gateErr != nil {
		return fmt.Errorf("M6 requires migration 011: %w", gateErr)
	}
	if gate.State == "OPEN" {
		var err error
		gate, err = projection.Freeze(ctx, s.db, "M6 schema and legacy boundary installation")
		if err != nil {
			return err
		}
	}
	if gate.State != "FROZEN" {
		return fmt.Errorf("M6 migration requires durable freeze")
	}
	var columns int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='ticket_histories' AND column_name IN ('origin','causality')").Scan(&columns); err != nil {
		return err
	}
	if columns == 0 {
		if _, err := s.db.ExecContext(ctx, "ALTER TABLE ticket_histories ADD COLUMN origin VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'legacy', ADD COLUMN causality JSON NULL"); err != nil {
			return err
		}
	} else if columns != 2 {
		return fmt.Errorf("M6 partial History migration")
	}
	for _, q := range strings.Split(assets.AutomationMigration, ";") {
		if strings.TrimSpace(q) != "" {
			if _, err := s.db.ExecContext(ctx, q); err != nil {
				return err
			}
		}
	}
	var dataset [16]byte
	var legacyThrough int64
	if err := s.db.QueryRowContext(ctx, "SELECT COALESCE(MAX(id),0) FROM ticket_histories").Scan(&legacyThrough); err != nil {
		return err
	}
	if _, err := rand.Read(dataset[:]); err != nil {
		return err
	}
	var existingColumn int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='auto_catalog' AND column_name='legacy_through'").Scan(&existingColumn); err != nil {
		return err
	}
	if existingColumn == 0 {
		if _, err := s.db.ExecContext(ctx, "ALTER TABLE auto_catalog ADD COLUMN legacy_through BIGINT NOT NULL DEFAULT 0"); err != nil {
			return err
		}
	}
	_, err = s.db.ExecContext(ctx, "INSERT INTO auto_catalog(organization_id,dataset_id,revision,enabled,disabled_through,legacy_through,generations,updated_at) SELECT DISTINCT organization_id,?,0,FALSE,0,?,JSON_OBJECT(),UTC_TIMESTAMP(6) FROM users ON DUPLICATE KEY UPDATE organization_id=VALUES(organization_id)", hex.EncodeToString(dataset[:]), legacyThrough)
	if err != nil {
		return err
	}
	if _, err = s.db.ExecContext(ctx, "INSERT INTO sync_projection_control_log(operation,reference_id,details,occurred_at) SELECT 'install_automation','016_automation',JSON_OBJECT('schema',16),UTC_TIMESTAMP(6) WHERE NOT EXISTS(SELECT 1 FROM sync_projection_control_log WHERE operation='install_automation')"); err != nil {
		return err
	}
	if err = s.DetectAutomation(ctx); err != nil {
		return err
	}
	// Remain frozen until all pre-migration API writers have been replaced.
	// A stale Store would otherwise emit new legacy histories after installation.
	return err
}

// DetectAutomation runs once at API startup. Lost installed metadata never falls back at write time.
func (s *Store) DetectAutomation(ctx context.Context) error {
	var count int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name IN ('auto_catalog','auto_rule_sets','auto_event_receipts','auto_isolations')").Scan(&count); err != nil {
		return err
	}
	var installed int
	err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM sync_projection_control_log WHERE operation='install_automation'").Scan(&installed)
	if err != nil && !projection.MissingTable(err) {
		return err
	}
	if count == 0 {
		if installed > 0 {
			return fmt.Errorf("installed automation metadata lost")
		}
		var columns int
		if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='ticket_histories' AND column_name='origin'").Scan(&columns); err != nil {
			return err
		}
		if columns > 0 {
			var causalHistory bool
			if err := s.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM ticket_histories WHERE origin IN ('user','auto') LIMIT 1)").Scan(&causalHistory); err != nil {
				return err
			}
			if causalHistory {
				return fmt.Errorf("causal History exists but automation metadata lost")
			}
		}
		return nil
	}
	if count != 4 {
		return fmt.Errorf("M6 partial control migration")
	}
	if installed == 0 {
		return fmt.Errorf("M6 installation provenance missing")
	}
	var columns int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='ticket_histories' AND column_name IN ('origin','causality')").Scan(&columns); err != nil {
		return err
	}
	if columns != 2 {
		return fmt.Errorf("M6 durable History columns missing")
	}
	s.RequireBusinessGate()
	if _, err := projection.ReadGate(ctx, s.db); err != nil {
		return err
	}
	s.automationReady.Store(true)
	return s.DetectNotifications(ctx)
}
func (s *Store) AutomationInstalled() bool { return s.automationReady.Load() }
func readCatalog(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, org int64, lock bool) (automation.Catalog, error) {
	var c automation.Catalog
	var raw []byte
	query := "SELECT organization_id,dataset_id,revision,enabled,disabled_through,legacy_through,generations FROM auto_catalog WHERE organization_id=?"
	if lock {
		query += " FOR SHARE"
	}
	err := q.QueryRowContext(ctx, query, org).Scan(&c.OrganizationID, &c.Dataset, &c.Revision, &c.Enabled, &c.DisabledThrough, &c.LegacyThrough, &raw)
	if err == nil {
		err = json.Unmarshal(raw, &c.Generations)
	}
	if err == nil && (len(c.Dataset) != 32 || c.Revision < 0 || c.DisabledThrough < 0 || c.DisabledThrough > c.Revision || c.LegacyThrough < 0) {
		err = fmt.Errorf("invalid automation catalog")
	}
	if err == nil {
		for id, generation := range c.Generations {
			if id < 1 || generation < 1 {
				err = fmt.Errorf("invalid automation cancellation generation")
			}
		}
	}
	if err == nil {
		_, e := hex.DecodeString(c.Dataset)
		if e != nil || c.Generations == nil || len(c.Generations) > 128 {
			err = fmt.Errorf("invalid automation catalog")
		}
	}
	return c, err
}
func (s *Store) AutomationCatalog(ctx context.Context, org int64) (automation.Catalog, error) {
	return readCatalog(ctx, s.db, org, false)
}
func (s *Store) rootCatalog(ctx context.Context, tx *sql.Tx, org int64) (*automation.Catalog, error) {
	if !s.automationReady.Load() {
		return nil, nil
	}
	c, err := readCatalog(ctx, tx, org, true)
	if err != nil {
		return nil, err
	}
	return &c, nil
}
func rootCause(c *automation.Catalog, t ticket.Ticket) (*causal.Cause, error) {
	if c == nil {
		return nil, nil
	}
	revision := int64(0)
	if c.Enabled {
		revision = c.Revision
	}
	cause := causal.Root(c.Dataset, t.OrganizationID, t.ID, t.Version, revision)
	return &cause, cause.Validate(causal.HardBytes)
}
func (s *Store) AutomationRuleSet(ctx context.Context, org, revision int64) (automation.RuleSet, error) {
	var set automation.RuleSet
	var raw []byte
	var hash string
	err := s.db.QueryRowContext(ctx, "SELECT config,config_sha256 FROM auto_rule_sets WHERE organization_id=? AND revision=?", org, revision).Scan(&raw, &hash)
	if err != nil {
		return set, err
	}
	if err = json.Unmarshal(raw, &set); err != nil {
		return set, err
	}
	if set.OrganizationID != org || set.Revision != revision || automation.Hash(set) != hash {
		return set, fmt.Errorf("immutable rule set mismatch")
	}
	return set, set.Validate()
}
func (s *Store) SaveAutomation(ctx context.Context, userID int64, r automation.SaveRequest) (automation.RuleSet, error) {
	if !s.automationReady.Load() {
		return automation.RuleSet{}, ticket.Invalid("自动化迁移尚未安装")
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return automation.RuleSet{}, err
	}
	defer tx.Rollback()
	if err = s.acquireBusinessWrite(ctx, tx); err != nil {
		return automation.RuleSet{}, err
	}
	u, err := loadUser(ctx, tx, userID, true)
	if err != nil {
		return automation.RuleSet{}, err
	}
	if !u.IsManager() {
		return automation.RuleSet{}, ticket.ErrActionForbidden
	}
	// Exclusive directory lock serializes publication with root selection and cancellation.
	var revision int64
	var enabled bool
	var through int64
	var raw []byte
	err = tx.QueryRowContext(ctx, "SELECT revision,enabled,disabled_through,generations FROM auto_catalog WHERE organization_id=? FOR UPDATE", u.OrganizationID).Scan(&revision, &enabled, &through, &raw)
	if err != nil {
		return automation.RuleSet{}, err
	}
	if revision != r.ExpectedRevision {
		return automation.RuleSet{}, ticket.ErrVersionConflict
	}
	old := map[int64]int64{}
	if err = json.Unmarshal(raw, &old); err != nil {
		return automation.RuleSet{}, err
	}
	previous := map[int64]automation.Rule{}
	if revision > 0 {
		var b []byte
		if err = tx.QueryRowContext(ctx, "SELECT config FROM auto_rule_sets WHERE organization_id=? AND revision=?", u.OrganizationID, revision).Scan(&b); err != nil {
			return automation.RuleSet{}, err
		}
		var set automation.RuleSet
		if err = json.Unmarshal(b, &set); err != nil {
			return automation.RuleSet{}, err
		}
		for _, rule := range set.Rules {
			previous[rule.ID] = rule
		}
	}
	if enabled && !r.Enabled {
		through = revision
	}
	set := automation.RuleSet{OrganizationID: u.OrganizationID, Revision: revision + 1, Semantics: 2, Rules: append([]automation.Rule{}, r.Rules...)}
	generations := map[int64]int64{}
	for id, g := range old {
		generations[id] = g + 1
	} // tombstones cancel absent IDs
	for i := range set.Rules {
		rule := &set.Rules[i]
		if rule.OperatorID != 0 || rule.Generation != 0 {
			return set, ticket.Invalid("规则操作者和代次由服务器生成")
		}
		rule.OperatorID = u.ID
		g := int64(1)
		if old[rule.ID] > 0 {
			g = old[rule.ID]
			p, exists := previous[rule.ID]
			if !exists || p.Enabled != rule.Enabled {
				g++
			}
		}
		rule.Generation = g
		if rule.Enabled {
			generations[rule.ID] = g
		} else {
			generations[rule.ID] = g + 1
		}
	}
	if len(generations) > 128 {
		return set, ticket.Invalid("规则身份总量不能超过128，取消墓碑不能删除")
	}
	if err = set.Validate(); err != nil {
		return set, err
	}
	for _, rule := range set.Rules {
		if rule.Action.Kind == "notify" && !s.NotificationsInstalled() {
			return set, ticket.Invalid("站内通知迁移尚未安装")
		}
	}
	b, _ := json.Marshal(set)
	gen, _ := json.Marshal(generations)
	if _, err = tx.ExecContext(ctx, "INSERT INTO auto_rule_sets(organization_id,revision,config,config_sha256,created_at) VALUES(?,?,?,?,UTC_TIMESTAMP(6))", u.OrganizationID, set.Revision, b, automation.Hash(set)); err != nil {
		return set, err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE auto_catalog SET revision=?,enabled=?,disabled_through=?,generations=?,updated_at=UTC_TIMESTAMP(6) WHERE organization_id=?", set.Revision, r.Enabled, through, gen, u.OrganizationID); err != nil {
		return set, err
	}
	if err = tx.Commit(); err != nil {
		return set, fmt.Errorf("automation publication result unknown: %w", err)
	}
	return set, nil
}
