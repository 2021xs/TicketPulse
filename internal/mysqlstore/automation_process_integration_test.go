//go:build integration && m2 && m6

package mysqlstore_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/go-sql-driver/mysql"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/config"
	"ticketpulse/internal/mysqlstore"
	"ticketpulse/internal/syncpipe"
	"ticketpulse/internal/ticket"
	"time"
)

func TestM601CLIIsolationReplayRetainsOriginalBytes(t *testing.T) {
	m := m6setup(t)
	if _, err := syncpipe.Bootstrap(context.Background(), m.state, m.queue); err != nil {
		t.Fatal(err)
	}
	var topicID string
	if err := m.db.QueryRow("SELECT topic_id FROM sync_kafka_pipeline").Scan(&topicID); err != nil {
		t.Fatal(err)
	}
	original := []byte("{invalid-json}")
	if err := m.store.AutomationIsolate(context.Background(), topicID, 0, 123, "invalid_json", original); err != nil {
		t.Fatal(err)
	}
	cfg, _ := mysql.ParseDSN(os.Getenv("TICKETPULSE_TEST_DSN"))
	cfg.DBName = m.name
	binary := os.Getenv("TICKETPULSE_AUTO_BINARY")
	if !strings.Contains(binary, "/.local/m6-final/bin/") {
		t.Fatal("owned CLI binary required")
	}
	command := func(mode string) []byte {
		t.Helper()
		cmd := exec.Command(binary, "-mode="+mode, "-partition=0", "-offset=123")
		cmd.Env = append(os.Environ(), "TICKETPULSE_AUTO_DSN="+cfg.FormatDSN())
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatal("isolation CLI", mode, err, string(out))
		}
		return out
	}
	diagnostic := command("isolation")
	replay := command("replay")
	var response struct{ Recovery syncpipe.RecordRef }
	if err := json.Unmarshal(replay, &response); err != nil {
		t.Fatal(err)
	}
	body, err := m.queue.ReadRecord(context.Background(), response.Recovery)
	if err != nil || !bytes.Equal(body, original) {
		t.Fatal("replay body changed", err)
	}
	var audits int
	if err = m.db.QueryRow("SELECT COUNT(*) FROM sync_projection_control_log WHERE operation='auto_isolation_replay'").Scan(&audits); err != nil || audits != 1 {
		t.Fatal(audits, err)
	}
	m6evidence(t, m, "isolation-cli", map[string]any{"diagnostic": json.RawMessage(diagnostic), "replay": json.RawMessage(replay), "body_unchanged": true, "audit_rows": audits})
}

type m6Binary struct {
	cmd     *exec.Cmd
	done    chan error
	log     string
	stopped bool
}

func m6StartBinary(t *testing.T, m *m2fixture, binary string, args []string, name string) *m6Binary {
	t.Helper()
	absolute, err := filepath.Abs(binary)
	if err != nil || !strings.Contains(absolute, string(filepath.Separator)+".local/m6-final/bin/") {
		t.Fatal("M6 immutable owned binary required", err)
	}
	cfg, err := mysql.ParseDSN(os.Getenv("TICKETPULSE_TEST_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.DBName = m.name
	environment := []string{}
	for _, v := range os.Environ() {
		if !strings.HasPrefix(v, "TICKETPULSE_DSN=") && !strings.HasPrefix(v, "TICKETPULSE_SYNC_DSN=") && !strings.HasPrefix(v, "TICKETPULSE_AUTO_DSN=") && !strings.HasPrefix(v, "TICKETPULSE_SEARCH_INDEX=") && !strings.HasPrefix(v, "TICKETPULSE_CK_DATABASE=") && !strings.HasPrefix(v, "TICKETPULSE_TARGET_VERSION=") {
			environment = append(environment, v)
		}
	}
	environment = append(environment, "TICKETPULSE_DSN="+cfg.FormatDSN(), "TICKETPULSE_SYNC_DSN="+cfg.FormatDSN(), "TICKETPULSE_AUTO_DSN="+cfg.FormatDSN(), "TICKETPULSE_SEARCH_INDEX="+m.name+"_tickets_v1", "TICKETPULSE_CK_DATABASE="+m.name+"_analytics_v1")
	dir := filepath.Join(os.Getenv("TICKETPULSE_M6_EVIDENCE_DIR"), t.Name())
	if err = os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	logPath := filepath.Join(dir, name+".log")
	log, err := os.OpenFile(logPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(absolute, args...)
	cmd.Env = environment
	cmd.Stdout = log
	cmd.Stderr = log
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	cmd.Dir = root
	if err = cmd.Start(); err != nil {
		log.Close()
		t.Fatal(err)
	}
	log.Close()
	p := &m6Binary{cmd: cmd, done: make(chan error, 1), log: logPath}
	go func() { p.done <- cmd.Wait() }()
	t.Cleanup(func() { p.stop(t, false) })
	return p
}
func (p *m6Binary) stop(t *testing.T, kill bool) {
	t.Helper()
	if p.stopped {
		return
	}
	p.stopped = true
	if kill {
		p.cmd.Process.Kill()
	} else {
		p.cmd.Process.Signal(os.Interrupt)
	}
	select {
	case <-p.done:
	case <-time.After(6 * time.Second):
		p.cmd.Process.Kill()
		select {
		case <-p.done:
		case <-time.After(time.Second):
			t.Error("owned M6 child did not exit")
		}
	}
}
func m6APIProcess(t *testing.T, m *m2fixture, name string) (*m6Binary, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	routing, _ := filepath.Abs("../../configs/local.json")
	p := m6StartBinary(t, m, os.Getenv("TICKETPULSE_API_BINARY"), []string{"-listen=" + addr, "-routing=" + routing}, name)
	url := "http://" + addr
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		res, err := http.Get(url + "/readyz")
		if err == nil {
			res.Body.Close()
			if res.StatusCode == 200 {
				return p, url
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatal("owned API never ready", p.log)
	return p, url
}
func TestM602ActualAPI_CDCAutoProcessRestartAndReplay(t *testing.T) {
	m := m6setup(t)
	comment := m6rule(2, "assignee_changed", "comment", 0)
	comment.Action.Content = "重启后完整的自动交接记录"
	m6save(t, m, []automation.Rule{m6rule(1, "created", "assign", 3), comment}, 0, true)
	if _, err := syncpipe.Bootstrap(context.Background(), m.state, m.queue); err != nil {
		t.Fatal(err)
	}
	timeline := []map[string]any{}
	mark := func(stage string) {
		timeline = append(timeline, map[string]any{"at": time.Now().UTC(), "stage": stage})
	}
	cdc := m6StartBinary(t, m, os.Getenv("TICKETPULSE_SYNC_BINARY"), []string{"-mode=capture", "-server-id=16002"}, "cdc-1")
	auto := m6StartBinary(t, m, os.Getenv("TICKETPULSE_AUTO_BINARY"), []string{"-quota-namespace=slim-process-test", "-global-rate=1000", "-global-burst=100", "-org-rate=1000", "-org-burst=100"}, "auto-1")
	api, url := m6APIProcess(t, m, "api-1")
	m.http.URL = url
	// The fixture server remains owned by its original cleanup; requests use the child URL.
	raw := m.call(t, "local-alice", "POST", "/tickets", request("process-before"), 201)
	var first ticket.CreateResult
	json.Unmarshal(raw, &first)
	mark("first-user-commit")
	m.wait(t, "first process cascade", func() bool {
		d, e := m.service.Detail(context.Background(), 5, first.Ticket.ID)
		return e == nil && d.Ticket.Version == 3
	})
	auto.stop(t, true)
	mark("auto-SIGKILL")
	raw = m.call(t, "local-alice", "POST", "/tickets", request("process-pending"), 201)
	var pending ticket.CreateResult
	json.Unmarshal(raw, &pending)
	mark("pending-user-commit")
	initial := m6history(t, m, pending.Ticket.ID)
	api.stop(t, true)
	cdc.stop(t, true)
	mark("api-cdc-SIGKILL")
	before, _ := m.queue.Progress(context.Background(), "auto")
	api, url = m6APIProcess(t, m, "api-2")
	m.http.URL = url
	cdc = m6StartBinary(t, m, os.Getenv("TICKETPULSE_SYNC_BINARY"), []string{"-mode=capture", "-server-id=16002"}, "cdc-2")
	auto = m6StartBinary(t, m, os.Getenv("TICKETPULSE_AUTO_BINARY"), []string{"-quota-namespace=slim-process-test", "-global-rate=1000", "-global-burst=100", "-org-rate=1000", "-org-burst=100"}, "auto-2")
	mark("three-binaries-restarted")
	m.wait(t, "pending replay after restart", func() bool {
		d, e := m.service.Detail(context.Background(), 5, pending.Ticket.ID)
		return e == nil && d.Ticket.Version == 3
	})
	var original []byte
	ends, _ := m.queue.Admin.ListEndOffsets(context.Background(), m.queue.Topic)
	for partition, limit := range ends[m.queue.Topic] {
		for offset := int64(0); offset < limit.Offset; offset++ {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			body, err := m.queue.ReadRecord(ctx, syncpipe.RecordRef{Topic: m.queue.Topic, Partition: partition, Offset: offset})
			cancel()
			if err != nil {
				t.Fatal(err)
			}
			var event syncpipe.Event
			json.Unmarshal(body, &event)
			if event.TicketID == pending.Ticket.ID && event.Version == 1 {
				original = body
				break
			}
		}
		if original != nil {
			break
		}
	}
	if original == nil {
		t.Fatal("real CDC body missing")
	}
	ref, err := m.queue.PublishBytes(context.Background(), original, "independent-offset-replay")
	if err != nil {
		t.Fatal(err)
	}
	mark("same-business-event-new-offset")
	m.wait(t, "replay offset completed", func() bool {
		p, e := m.queue.Progress(context.Background(), "auto")
		if e != nil {
			return false
		}
		for _, x := range p {
			if x.Partition == ref.Partition {
				return x.Committed > ref.Offset
			}
		}
		return false
	})
	final, _ := m.service.Detail(context.Background(), 5, pending.Ticket.ID)
	if final.Ticket.Version != 3 || len(final.Comments) != 1 || len(final.History) != 3 || final.History[2].Cause.RootEventID != initial.Cause.RootEventID {
		t.Fatal(final)
	}
	after, _ := m.queue.Progress(context.Background(), "auto")
	mark("reconciled")
	auto.stop(t, false)
	cdc.stop(t, false)
	api.stop(t, false)
	m6evidence(t, m, "actual-process-restart", map[string]any{"timeline": timeline, "initial_history": initial, "final": final, "before_offsets": before, "after_offsets": after, "replay": ref, "actual_binaries": true})
}
func TestM601CrashChild(t *testing.T) {
	stage := os.Getenv("TICKETPULSE_M6_CRASH_STAGE")
	if stage == "" {
		t.Skip("only owned crash parent")
	}
	dsn := os.Getenv("TICKETPULSE_AUTO_DSN")
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || !strings.HasPrefix(cfg.DBName, "ticketpulse_test_") || !strings.Contains(cfg.Addr, "/.local/m6-final/") {
		t.Fatal("owned random crash database required")
	}
	db, err := mysqlstore.Open(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store := mysqlstore.New(db)
	if err = store.DetectAutomation(context.Background()); err != nil {
		t.Fatal(err)
	}
	var id int64
	if _, err = fmt.Sscan(os.Getenv("TICKETPULSE_M6_CRASH_TICKET"), &id); err != nil {
		t.Fatal(err)
	}
	routing, err := config.LoadRouting("../../configs/local.json")
	if err != nil {
		t.Fatal(err)
	}
	service, err := ticket.NewService(store, routing)
	if err != nil {
		t.Fatal(err)
	}
	detail, err := service.Detail(context.Background(), 5, id)
	if err != nil {
		t.Fatal(err)
	}
	h := detail.History[0]
	set, err := store.AutomationRuleSet(context.Background(), 1, h.Cause.RuleSetRevision)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := store.AutomationCatalog(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	crash := func() error { syscall.Kill(os.Getpid(), syscall.SIGKILL); select {} }
	hooks := &mysqlstore.AutoHooks{}
	if stage == "before_commit" {
		hooks.BeforeCommit = crash
	} else if stage == "after_commit" {
		hooks.AfterCommit = crash
	} else {
		t.Fatal("unknown crash stage")
	}
	store.ExecuteAutomation(context.Background(), catalog.Dataset, 1, h, set, set.Select(h), 8, 2048, hooks)
	t.Fatal("crash not reached")
}
func TestM601ActualSIGKILLAtomicCommitBoundaries(t *testing.T) {
	m := m6setup(t)
	set := m6save(t, m, []automation.Rule{m6rule(1, "created", "assign", 3)}, 0, true)
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	results := []map[string]any{}
	for _, stage := range []string{"before_commit", "after_commit"} {
		created := m.create(t, 1, request("crash-"+stage))
		h := m6history(t, m, created.Ticket.ID)
		cfg, _ := mysql.ParseDSN(os.Getenv("TICKETPULSE_TEST_DSN"))
		cfg.DBName = m.name
		cmd := exec.Command(self, "-test.run=^TestM601CrashChild$", "-test.v")
		cmd.Env = append(os.Environ(), "TICKETPULSE_AUTO_DSN="+cfg.FormatDSN(), "TICKETPULSE_M6_CRASH_TICKET="+fmt.Sprint(h.TicketID), "TICKETPULSE_M6_CRASH_STAGE="+stage)
		start := time.Now().UTC()
		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatal("child survived crash", string(out))
		}
		dir := filepath.Join(os.Getenv("TICKETPULSE_M6_EVIDENCE_DIR"), t.Name())
		os.MkdirAll(dir, 0700)
		os.WriteFile(filepath.Join(dir, stage+".log"), out, 0600)
		d, _ := m.service.Detail(context.Background(), 5, h.TicketID)
		r, readErr := m.store.AutomationReceipt(context.Background(), 1, h.TicketID, 1)
		if readErr != nil {
			t.Fatal(readErr)
		}
		if stage == "before_commit" && (d.Ticket.Version != 1 || r != nil) {
			t.Fatal("uncommitted effect leaked", d, r)
		}
		if stage == "after_commit" && (d.Ticket.Version != 2 || r == nil) {
			t.Fatal("committed effect missing", d, r)
		}
		replay, e := m6execute(t, m, h, set, nil)
		if e != nil || replay.State != "applied" {
			t.Fatal(replay, e)
		}
		final, _ := m.service.Detail(context.Background(), 5, h.TicketID)
		if final.Ticket.Version != 2 || len(final.History) != 2 {
			t.Fatal(final)
		}
		results = append(results, map[string]any{"stage": stage, "started": start, "observed": time.Now().UTC(), "killed_pid": cmd.ProcessState.Pid(), "before_recovery": d, "receipt_before_recovery": r, "final": final})
	}
	m6evidence(t, m, "SIGKILL", results)
}
