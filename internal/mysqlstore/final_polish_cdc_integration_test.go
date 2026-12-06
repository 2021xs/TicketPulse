//go:build integration && m2

package mysqlstore_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"github.com/go-sql-driver/mysql"
	"os"
	"os/exec"
	"reflect"
	"testing"

	"ticketpulse/internal/syncpipe"
	"ticketpulse/internal/ticket"
	"time"
)

func polishCapture(m *m2fixture, address string) *syncpipe.Capture {
	return &syncpipe.Capture{Store: m.state, Queue: m.queue, Config: syncpipe.CaptureConfig{Address: address, User: os.Getenv("TICKETPULSE_CDC_USER"), Password: os.Getenv("TICKETPULSE_CDC_PASSWORD"), ServerID: 16061}}
}
func polishEndOffsets(t *testing.T, m *m2fixture) map[int32]int64 {
	t.Helper()
	ends, err := m.queue.Admin.ListEndOffsets(context.Background(), m.queue.Topic)
	if err != nil {
		t.Fatal(err)
	}
	result := map[int32]int64{}
	for p := int32(0); p < m.queue.Partitions; p++ {
		e, ok := ends.Lookup(m.queue.Topic, p)
		if !ok || e.Err != nil {
			t.Fatal("end unavailable", p, e)
		}
		result[p] = e.Offset
	}
	return result
}
func requirePolishSecondSource(t *testing.T) string {
	t.Helper()
	address := os.Getenv("TICKETPULSE_POLISH_SOURCE_B_ADDR")
	uuid := os.Getenv("TICKETPULSE_POLISH_SOURCE_B_UUID")
	if address != "127.0.0.1:33319" || uuid == "" || uuid == os.Getenv("TICKETPULSE_TEST_SERVER_UUID") {
		t.Fatal("owned independent second MySQL required")
	}
	return address
}

func TestFinalPolishCDCDefaultSameSourceAndRestart(t *testing.T) {
	m := newM2(t)
	made := m.create(t, 1, request("polish-cdc-normal"))
	var previous syncpipe.Checkpoint
	for round := 0; round < 2; round++ {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		published := make(chan syncpipe.Event, 4)
		c := polishCapture(m, os.Getenv("TICKETPULSE_CDC_ADDR"))
		c.AfterPublished = func(e syncpipe.Event, _ syncpipe.RecordRef) error { published <- e; return nil }
		go func() { done <- c.Run(ctx) }()
		stop := func() {
			cancel()
			select {
			case err := <-done:
				if err != nil && !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			case <-time.After(12 * time.Second):
				t.Fatal("capture cancellation timeout")
			}
		}
		m.wait(t, "same source bootstrap", func() bool {
			cp, err := m.state.Checkpoint(context.Background())
			return err == nil && cp.BootstrapComplete
		})
		if round == 1 {
			cp, err := m.state.Checkpoint(context.Background())
			if err != nil || cp.ServerUUID != previous.ServerUUID || cp.File != previous.File || cp.Pos < previous.Pos {
				stop()
				t.Fatal("restart reset checkpoint", cp, previous, err)
			}
		}
		version := int64(round + 1)
		if _, err := m.service.Comment(context.Background(), 1, ticket.CommentRequest{ActionRequest: ticket.ActionRequest{TicketID: made.Ticket.ID, ExpectedVersion: version}, Content: "合成同源提交"}); err != nil {
			stop()
			t.Fatal(err)
		}
		select {
		case event := <-published:
			if event.Version != version+1 || event.Commit.ServerUUID != os.Getenv("TICKETPULSE_TEST_SERVER_UUID") {
				stop()
				t.Fatal("wrong live event", event)
			}
			m.wait(t, "confirmed checkpoint", func() bool {
				cp, err := m.state.Checkpoint(context.Background())
				return err == nil && cp.File == event.Commit.File && cp.Pos >= event.Commit.Pos
			})
		case <-time.After(10 * time.Second):
			stop()
			t.Fatal("same source live capture missing")
		}
		stop()
		var err error
		previous, err = m.state.Checkpoint(context.Background())
		if err != nil {
			t.Fatal(err)
		}
	}
	m6evidence(t, m, "same-source-restart", map[string]any{"checkpoint": previous, "rounds": 2, "live_versions": []int{2, 3}})
}

func TestFinalPolishCDCDefaultMismatchBeforeBootstrap(t *testing.T) {
	address := requirePolishSecondSource(t)
	for _, stage := range []string{"fresh", "incomplete", "completed"} {
		t.Run(stage, func(t *testing.T) {
			m := newM2(t)
			m.create(t, 1, request("polish-cdc-mismatch"))
			if stage != "fresh" {
				p, err := syncpipe.CurrentPosition(context.Background(), m.db)
				if err != nil {
					t.Fatal(err)
				}
				if err = m.state.SaveCheckpoint(context.Background(), p, stage == "completed"); err != nil {
					t.Fatal(err)
				}
			}
			before, oldErr := m.state.Checkpoint(context.Background())
			ends := polishEndOffsets(t, m)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := polishCapture(m, address).Run(ctx)
			if !errors.Is(err, syncpipe.ErrCaptureSourceMismatch) {
				t.Fatal("real different UUID was not rejected", err)
			}
			after, newErr := m.state.Checkpoint(context.Background())
			if stage == "fresh" {
				if !errors.Is(oldErr, sql.ErrNoRows) || !errors.Is(newErr, sql.ErrNoRows) {
					t.Fatal("wrong source created checkpoint", before, after, oldErr, newErr)
				}
			} else if newErr != nil || before != after {
				t.Fatal("checkpoint moved", before, after, newErr)
			}
			if !reflect.DeepEqual(ends, polishEndOffsets(t, m)) {
				t.Fatal("mismatch published snapshot or live record")
			}
			m6evidence(t, m, "mismatch-"+stage, map[string]any{"state_source_uuid": os.Getenv("TICKETPULSE_TEST_SERVER_UUID"), "actual_source_uuid": os.Getenv("TICKETPULSE_POLISH_SOURCE_B_UUID"), "before": before, "after": after, "checkpoint_absent": stage == "fresh", "offsets_unchanged": ends, "error": err.Error()})
		})
	}
}

func polishCLIMismatch(t *testing.T) {
	m := newM2(t)
	address := requirePolishSecondSource(t)
	before := polishEndOffsets(t, m)
	cfg, parseErr := mysql.ParseDSN(os.Getenv("TICKETPULSE_TEST_DSN"))
	if parseErr != nil {
		t.Fatal(parseErr)
	}
	cfg.DBName = m.name
	env := append(os.Environ(), "TICKETPULSE_SYNC_DSN="+cfg.FormatDSN(), "TICKETPULSE_CDC_ADDR="+address)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Getenv("TICKETPULSE_SYNC_BINARY"), "-mode=capture", "-server-id=16062")
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err == nil || ctx.Err() != nil || !bytes.Contains(out, []byte("CDC_SOURCE_MISMATCH")) {
		t.Fatal("capture CLI did not refuse wrong source within budget", err)
	}
	if _, err = m.state.Checkpoint(context.Background()); err != sql.ErrNoRows {
		t.Fatal("wrong source created checkpoint", err)
	}
	if !reflect.DeepEqual(before, polishEndOffsets(t, m)) {
		t.Fatal("wrong source published records")
	}
}
func errText(state *os.ProcessState) string { return state.String() }

func TestFinalPolishCDCCLIMismatchStopsWithoutCheckpoint(t *testing.T) { polishCLIMismatch(t) }
