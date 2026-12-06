//go:build integration && m2 && m6

package mysqlstore_test

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/go-sql-driver/mysql"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/mysqlstore"
	"time"
)

func TestM6ProductLegacyFrozenSetSurvivesUpgrade(t *testing.T) {
	m := productSetup(t)
	r := m6rule(1, "created", "assign", 3)
	r.Generation = 1
	r.OperatorID = 5
	legacy := automation.RuleSet{OrganizationID: 1, Revision: 1, Semantics: 1, Rules: []automation.Rule{r}}
	raw, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = m.db.Exec("INSERT INTO auto_rule_sets(organization_id,revision,config,config_sha256,created_at) VALUES(1,1,?,?,UTC_TIMESTAMP(6))", raw, automation.Hash(legacy)); err != nil {
		t.Fatal(err)
	}
	if _, err = m.db.Exec(`UPDATE auto_catalog SET revision=1,enabled=TRUE,generations=JSON_OBJECT('1',1) WHERE organization_id=1`); err != nil {
		t.Fatal(err)
	}
	made := m.create(t, 1, request("legacy-before-upgrade"))
	h := m6history(t, m, made.Ticket.ID)
	r.Generation = 0
	r.OperatorID = 0
	r.Action.AssigneeID = 11
	newSet := m6save(t, m, []automation.Rule{r, notifyRule(2, "awaiting_confirmation", "creator")}, 1, true)
	loaded, err := m.store.AutomationRuleSet(context.Background(), 1, 1)
	if err != nil || loaded.Semantics != 1 || automation.Hash(loaded) != automation.Hash(legacy) {
		t.Fatal("old set reinterpreted", loaded, err)
	}
	receipt, err := m6execute(t, m, h, loaded, nil)
	if err != nil || receipt.State != "applied" {
		t.Fatal(receipt, err)
	}
	final, err := m.service.Detail(context.Background(), 5, h.TicketID)
	if err != nil || final.Ticket.AssigneeID == nil || *final.Ticket.AssigneeID != 3 || newSet.Semantics != 2 {
		t.Fatal(final, newSet, err)
	}
	fresh := mysqlstore.New(m.db)
	if err = fresh.DetectAutomation(context.Background()); err != nil || !fresh.NotificationsInstalled() {
		t.Fatal("upgrade restart detection", err)
	}
	if err = fresh.InstallNotifications(context.Background()); err != nil {
		t.Fatal("migration repeat", err)
	}
	var installed int
	if err = m.db.QueryRow("SELECT COUNT(*) FROM sync_projection_control_log WHERE operation='install_notifications'").Scan(&installed); err != nil || installed != 1 {
		t.Fatal(installed, err)
	}
	m6evidence(t, m, "legacy-upgrade", map[string]any{"legacy": loaded, "new": newSet, "receipt": receipt, "final": final, "old_hash": automation.Hash(legacy), "installation_rows": installed})
}

func TestM6ProductNotificationActualSIGKILL(t *testing.T) {
	m := productSetup(t)
	set := m6save(t, m, []automation.Rule{notifyRule(1, "created", "creator")}, 0, true)
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	var outcomes []map[string]any
	for _, stage := range []string{"before_commit", "after_commit"} {
		made := m.create(t, 1, request("notify-kill-"+stage))
		h := m6history(t, m, made.Ticket.ID)
		cfg, err := mysql.ParseDSN(os.Getenv("TICKETPULSE_TEST_DSN"))
		if err != nil {
			t.Fatal(err)
		}
		cfg.DBName = m.name
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		cmd := exec.CommandContext(ctx, self, "-test.run=^TestM601CrashChild$", "-test.v")
		cmd.Env = append(os.Environ(), "TICKETPULSE_AUTO_DSN="+cfg.FormatDSN(), "TICKETPULSE_M6_CRASH_TICKET="+fmt.Sprint(h.TicketID), "TICKETPULSE_M6_CRASH_STAGE="+stage)
		out, runErr := cmd.CombinedOutput()
		cancel()
		status, ok := cmd.ProcessState.Sys().(syscall.WaitStatus)
		if runErr == nil || !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
			t.Fatal("required actual SIGKILL", runErr, string(out))
		}
		dir := filepath.Join(os.Getenv("TICKETPULSE_M6_EVIDENCE_DIR"), t.Name())
		if err = os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, stage+".log"), out, 0600); err != nil {
			t.Fatal(err)
		}
		receipt, err := m.store.AutomationReceipt(context.Background(), 1, h.TicketID, 1)
		if err != nil {
			t.Fatal(err)
		}
		count := notificationCount(t, m, h.TicketID)
		if stage == "before_commit" && (receipt != nil || count != 0) {
			t.Fatal("uncommitted notification escaped", receipt, count)
		}
		if stage == "after_commit" && (receipt == nil || count != 1) {
			t.Fatal("committed notification missing", receipt, count)
		}
		recovered, err := m6execute(t, m, h, set, nil)
		if err != nil || recovered.State != "applied" || recovered.OutputVersion != 0 || notificationCount(t, m, h.TicketID) != 1 {
			t.Fatal(recovered, err)
		}
		detail, err := m.service.Detail(context.Background(), 5, h.TicketID)
		if err != nil || detail.Ticket.Version != 1 || len(detail.History) != 1 {
			t.Fatal(detail, err)
		}
		outcomes = append(outcomes, map[string]any{"stage": stage, "killed_pid": cmd.ProcessState.Pid(), "notification_rows_before_recovery": count, "receipt_before_recovery": receipt, "recovered": recovered, "detail": detail})
	}
	m6evidence(t, m, "notify-SIGKILL", outcomes)
}
