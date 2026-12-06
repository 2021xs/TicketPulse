//go:build integration && m2 && m3 && m6

package mysqlstore_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"github.com/go-sql-driver/mysql"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"ticketpulse/internal/analytics"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/flowlimit"
	"ticketpulse/internal/mysqlstore"
	"ticketpulse/internal/projection"
	"ticketpulse/internal/search"
	"ticketpulse/internal/syncpipe"
	"ticketpulse/internal/ticket"
	"time"
)

// SQL connection IDs bind observations to the new schema. The general log records
// prepared Execute entries missing from this server's digest aggregate.
func m6SQLThreads(t *testing.T, admin *sql.DB, schema string) map[uint64]bool {
	t.Helper()
	rows, err := admin.Query("SELECT PROCESSLIST_ID FROM performance_schema.threads WHERE PROCESSLIST_DB=? AND PROCESSLIST_ID IS NOT NULL", schema)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	ids := map[uint64]bool{}
	for rows.Next() {
		var id uint64
		if err = rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids[id] = true
	}
	rows.Close()
	// Idle pools may open another connection before the measured start.
	// Include every connection to this newly created schema, not only active threads.
	connections, err := admin.Query("SELECT DISTINCT thread_id FROM mysql.general_log WHERE command_type='Connect' AND argument LIKE ?", "% on "+schema+" using%")
	if err != nil {
		t.Fatal(err)
	}
	defer connections.Close()
	for connections.Next() {
		var id uint64
		if err = connections.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids[id] = true
	}
	return ids
}
func m6SQLLog(t *testing.T, admin *sql.DB, schema string, start, end time.Time, ids map[uint64]bool) map[string]any {
	t.Helper()
	// Connections can be opened between the initial inventory and measurement start.
	// The schema is new, so an end-of-window connection inventory is unambiguous.
	for id := range m6SQLThreads(t, admin, schema) {
		ids[id] = true
	}
	rows, err := admin.Query("SELECT event_time,thread_id,command_type,argument FROM mysql.general_log WHERE event_time>=? AND event_time<=? ORDER BY event_time LIMIT 20000", start, end)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	type row struct {
		At, Command, SQL string
		Thread           uint64
	}
	all := []row{}
	ignored := map[string]int64{}
	for rows.Next() {
		var r row
		var at []byte
		if err = rows.Scan(&at, &r.Thread, &r.Command, &r.SQL); err != nil {
			t.Fatal(err)
		}
		r.At = string(at)
		all = append(all, r)
		if r.Command == "Connect" && strings.Contains(r.SQL, " on "+schema+" using") {
			ids[r.Thread] = true
		}
	}
	if len(all) >= 20000 {
		t.Fatal("SQL observation exceeds fixed bound")
	}
	total, reads, writes, commits, begins := int64(0), int64(0), int64(0), int64(0), int64(0)
	aggregate := map[string]int64{}
	samples := []row{}
	literals := regexp.MustCompile("'(?:''|\\.|[^'])*'")
	numbers := regexp.MustCompile("[0-9]+([.][0-9]+)?")
	for _, r := range all {
		if !ids[r.Thread] {
			continue
		}
		if r.Command != "Execute" && r.Command != "Query" {
			ignored[r.Command]++
			continue
		}
		total++
		upper := strings.ToUpper(strings.TrimSpace(r.SQL))
		switch {
		case strings.HasPrefix(upper, "SELECT"):
			reads++
		case strings.HasPrefix(upper, "INSERT"), strings.HasPrefix(upper, "UPDATE"), strings.HasPrefix(upper, "DELETE"):
			writes++
		case upper == "COMMIT":
			commits++
		case strings.HasPrefix(upper, "START TRANSACTION"):
			begins++
		}
		r.SQL = numbers.ReplaceAllString(literals.ReplaceAllString(r.SQL, "?"), "?")
		aggregate[r.SQL]++
		samples = append(samples, r)
	}
	path := filepath.Join(os.Getenv("TICKETPULSE_M6_EVIDENCE_DIR"), t.Name()+"-sql-executions.json")
	os.MkdirAll(filepath.Dir(path), 0700)
	raw, _ := json.MarshalIndent(samples, "", "  ")
	if err = os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return map[string]any{"total_statements": total, "reads": reads, "writes": writes, "explicit_commits_including_read_snapshots": commits, "begin_statements": begins, "aggregate": aggregate, "ignored_protocol_entries": ignored, "observer_reads_included": true, "source": "owned mysql.general_log query/execute entries with thread IDs, including statement setup and read snapshots", "evidence_file": filepath.Base(path), "logging_overhead": "enabled equally in all arms; not production latency"}
}

type m6Digest struct {
	Digest, SQL string
	Count       int64
}

func m6Digests(t *testing.T, admin *sql.DB, schema string) map[string]m6Digest {
	t.Helper()
	rows, err := admin.Query("SELECT DIGEST,COALESCE(DIGEST_TEXT,''),COUNT_STAR FROM performance_schema.events_statements_summary_by_digest WHERE SCHEMA_NAME=?", schema)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]m6Digest{}
	for rows.Next() {
		var d m6Digest
		if err = rows.Scan(&d.Digest, &d.SQL, &d.Count); err != nil {
			t.Fatal(err)
		}
		out[d.Digest] = d
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

type m6LogPosition struct {
	File     string
	Position uint64
}

func m6LogHead(t *testing.T, admin *sql.DB) m6LogPosition {
	t.Helper()
	rows, err := admin.Query("SHOW BINARY LOG STATUS")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	columns, _ := rows.Columns()
	vals := make([]sql.RawBytes, len(columns))
	ptr := make([]any, len(columns))
	for i := range vals {
		ptr[i] = &vals[i]
	}
	if !rows.Next() {
		t.Fatal("binlog position absent")
	}
	if err = rows.Scan(ptr...); err != nil {
		t.Fatal(err)
	}
	pos, e := strconv.ParseUint(string(vals[1]), 10, 64)
	if e != nil {
		t.Fatal(e)
	}
	return m6LogPosition{string(vals[0]), pos}
}
func m6LogDelta(t *testing.T, admin *sql.DB, schema string, before, after m6LogPosition) map[string]any {
	t.Helper()
	if before.File != after.File {
		t.Fatal("bounded experiment rotated binlog; stop instead of inventing bytes")
	}
	rows, err := admin.Query("SHOW BINLOG EVENTS IN '" + before.File + "' FROM " + fmt.Sprint(before.Position) + " LIMIT 10000")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	events := []map[string]any{}
	counts := map[string]int64{}
	tables := map[string]int64{}
	inTx := map[string]bool{}
	business, control := 0, 0
	last := before.Position
	for rows.Next() {
		var file, kind, info string
		var pos, end uint64
		var sid uint32
		if err = rows.Scan(&file, &pos, &kind, &sid, &end, &info); err != nil {
			t.Fatal(err)
		}
		if pos >= after.Position {
			break
		}
		last = end
		counts[kind]++
		events = append(events, map[string]any{"file": file, "position": pos, "end": end, "type": kind, "info": info})
		if kind == "Table_map" {
			marker := "(" + schema + "."
			if index := strings.Index(info, marker); index >= 0 {
				table := strings.TrimSuffix(info[index+len(marker):], ")")
				inTx[table] = true
				tables[table]++
			}
		}
		if kind == "Xid" {
			if len(inTx) > 0 {
				if inTx["tickets"] {
					business++
				} else {
					control++
				}
			}
			inTx = map[string]bool{}
		}
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	if last != after.Position {
		t.Fatal("binlog event bound insufficient", last, after.Position)
	}
	return map[string]any{"before": before, "after": after, "bytes": after.Position - before.Position, "event_counts": counts, "schema_table_maps": tables, "business_commits": business, "control_write_commits": control, "events": events, "scope": "owned server bytes; table maps attribute commits to this random schema; read-only commits are not binlogged"}
}
func m6Percentiles(values []float64) map[string]float64 {
	out := map[string]float64{}
	if len(values) == 0 {
		return out
	}
	v := append([]float64{}, values...)
	sort.Float64s(v)
	for k, p := range map[string]float64{"p50": .5, "p95": .95, "p99": .99} {
		n := float64(len(v)-1) * p
		i, j := int(math.Floor(n)), int(math.Ceil(n))
		out[k] = v[i] + (v[j]-v[i])*(n-float64(i))
	}
	return out
}
func m6HTTPRequest(ctx context.Context, url, method, path string, body any) ([]byte, int, time.Duration, error) {
	var data []byte
	if body != nil {
		data, _ = json.Marshal(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, url+"/api/v1"+path, bytes.NewReader(data))
	if err != nil {
		return nil, 0, 0, err
	}
	req.Header.Set("Authorization", "Bearer local-alice")
	req.Header.Set("Content-Type", "application/json")
	start := time.Now()
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, 0, time.Since(start), err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	return raw, res.StatusCode, time.Since(start), err
}

func TestM6FinalBoundedFullChain(t *testing.T) {
	// Fixed twelve roots, one arrival every 50ms, no peak search, one run per arm.
	// -race is intentional correctness instrumentation, so latency is not production capacity.
	const roots = 12
	adminConfig, _ := mysql.ParseDSN(os.Getenv("TICKETPULSE_TEST_DSN"))
	observer, err := sql.Open("mysql", adminConfig.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Close()
	var originalLog bool
	var originalOutput string
	if err = observer.QueryRow("SELECT @@global.general_log,@@global.log_output").Scan(&originalLog, &originalOutput); err != nil || originalLog {
		t.Fatal("cost log requires initially disabled owned logger", err)
	}
	if _, err = observer.Exec("SET GLOBAL log_output='TABLE'"); err != nil {
		t.Fatal(err)
	}
	if _, err = observer.Exec("SET GLOBAL general_log=ON"); err != nil {
		t.Fatal(err)
	}
	defer func() {
		observer.Exec("SET GLOBAL general_log=OFF")
		observer.Exec("SET GLOBAL log_output=?", originalOutput)
	}()
	for _, mode := range []string{"disabled", "none", "token"} {
		t.Run(mode, func(t *testing.T) {
			f := newM3(t)
			if err := projection.EnsureSchema(context.Background(), f.db); err != nil {
				t.Fatal(err)
			}
			if err := f.store.InstallAutomation(context.Background()); err != nil {
				t.Fatal(err)
			}
			g, _ := projection.ReadGate(context.Background(), f.db)
			if _, err := projection.Resume(context.Background(), f.db, *g.FreezeID); err != nil {
				t.Fatal(err)
			}
			handover := m6rule(2, "assignee_changed", "comment", 0)
			handover.Action.Content = "有界实验的自动交接说明"
			m6save(t, f.m2fixture, []automation.Rule{m6rule(1, "created", "assign", 3), handover}, 0, true)
			cfg, _ := mysql.ParseDSN(os.Getenv("TICKETPULSE_TEST_DSN"))
			admin, err := sql.Open("mysql", cfg.FormatDSN())
			if err != nil {
				t.Fatal(err)
			}
			defer admin.Close()
			cfg.DBName = f.name
			pipelineDB, err := mysqlstore.Open(context.Background(), cfg.FormatDSN())
			if err != nil {
				t.Fatal(err)
			}
			defer pipelineDB.Close()
			f.state.DB = pipelineDB
			autoDB, err := mysqlstore.Open(context.Background(), cfg.FormatDSN())
			if err != nil {
				t.Fatal(err)
			}
			defer autoDB.Close()
			autoStore := mysqlstore.New(autoDB)
			if err = autoStore.DetectAutomation(context.Background()); err != nil {
				t.Fatal(err)
			}
			f.startCapture(t)
			f.startConsumer(t)
			f.startCK(t)
			var quota *flowlimit.Redis
			var autoCancel context.CancelFunc
			var autoDone chan error
			if mode != "disabled" {
				if mode == "token" {
					quota, err = flowlimit.NewRedis(os.Getenv("TICKETPULSE_REDIS_ADDR"), "", flowlimit.Config{Global: flowlimit.Limit{Rate: 8, Burst: 2}, Organization: flowlimit.Limit{Rate: 8, Burst: 2}, Prefix: fmt.Sprintf("chain_%d", time.Now().UnixNano()), Algorithm: "token"})
					if err != nil {
						t.Fatal(err)
					}
					defer quota.Close()
				}
				consumer := &syncpipe.AutoConsumer{Store: autoStore, State: &syncpipe.StateStore{DB: autoDB, Schema: f.name}, Queue: f.queue, Inflight: 2}
				if quota != nil {
					consumer.Quota = quota
				}
				ctx, cancel := context.WithCancel(context.Background())
				autoCancel = cancel
				autoDone = make(chan error, 1)
				go func() { autoDone <- consumer.Run(ctx) }()
				defer func() {
					cancel()
					select {
					case <-autoDone:
					case <-time.After(6 * time.Second):
						t.Error("Auto stop timeout")
					}
				}()
			}
			starts, err := f.queue.Admin.ListEndOffsets(context.Background(), f.queue.Topic)
			if err != nil {
				t.Fatal(err)
			}
			digestsBefore := m6Digests(t, admin, f.name)
			binlogBefore := m6LogHead(t, admin)
			beforePools := map[string]sql.DBStats{"http": f.db.Stats(), "pipeline": pipelineDB.Stats(), "auto": autoDB.Stats()}
			threadIDs := m6SQLThreads(t, admin, f.name)
			var poolMu sync.Mutex
			poolSamples := []map[string]any{}
			stopSample := make(chan struct{})
			sampleDone := make(chan struct{})
			go func() {
				defer close(sampleDone)
				ticker := time.NewTicker(50 * time.Millisecond)
				defer ticker.Stop()
				for {
					select {
					case <-stopSample:
						return
					case at := <-ticker.C:
						poolMu.Lock()
						poolSamples = append(poolSamples, map[string]any{"at": at, "http": f.db.Stats(), "pipeline": pipelineDB.Stats(), "auto": autoDB.Stats()})
						poolMu.Unlock()
					}
				}
			}()
			started := time.Now()
			deadlineCtx, deadlineCancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer deadlineCancel()
			requests := []map[string]any{}
			httpMS := []float64{}
			made := []ticket.Ticket{}
			polls := []map[string]any{}
			firstSeenMS := []float64{}
			for n := 0; n < roots; n++ {
				if wait := time.Until(started.Add(time.Duration(n) * 50 * time.Millisecond)); wait > 0 {
					time.Sleep(wait)
				}
				req := request(fmt.Sprintf("bounded-%02d", n))
				req.Title = fmt.Sprintf("自动化有界工单 %02d", n)
				at := time.Now()
				body, status, elapsed, e := m6HTTPRequest(deadlineCtx, f.http.URL, http.MethodPost, "/tickets", req)
				if e != nil || status != 201 {
					t.Fatal(status, e, string(body))
				}
				var result ticket.CreateResult
				if e = json.Unmarshal(body, &result); e != nil {
					t.Fatal(e)
				}
				made = append(made, result.Ticket)
				httpMS = append(httpMS, elapsed.Seconds()*1000)
				requests = append(requests, map[string]any{"ordinal": n, "intended_after_ms": n * 50, "sent_at": at.UTC(), "latency_ms": elapsed.Seconds() * 1000, "result": result})
			}
			visible := map[int64]bool{}
			for len(visible) < roots && deadlineCtx.Err() == nil {
				for _, item := range made {
					if visible[item.ID] {
						continue
					}
					body, status, d, e := m6HTTPRequest(deadlineCtx, f.http.URL, http.MethodGet, "/search/tickets?ticket_no="+item.TicketNo+"&sort=id&order=asc&page_size=1", nil)
					found := false
					if e == nil && status == 200 {
						var page search.Result
						if json.Unmarshal(body, &page) == nil && len(page.Items) == 1 && page.Items[0].ID == item.ID {
							found = true
							visible[item.ID] = true
							firstSeenMS = append(firstSeenMS, time.Since(item.CreatedAt).Seconds()*1000)
						}
					}
					polls = append(polls, map[string]any{"at": time.Now().UTC(), "ticket": item.ID, "status": status, "latency_ms": d.Seconds() * 1000, "first_found": found, "error": fmt.Sprint(e)})
					if e != nil || status >= 500 {
						t.Fatal("Search error", status, e)
					}
				}
				if len(visible) < roots {
					time.Sleep(50 * time.Millisecond)
				}
			}
			if len(visible) != roots {
				t.Fatal("Search visibility fixed deadline")
			}
			targetVersion := int64(1)
			effectsExpected := 0
			if mode != "disabled" {
				targetVersion = 3
				effectsExpected = roots * 2
			}
			f.await(t, "fixed root versions and all group progress", func() bool {
				var count int
				if err := f.db.QueryRow("SELECT COUNT(*) FROM tickets WHERE version=?", targetVersion).Scan(&count); err != nil || count != roots {
					return false
				}
				// Effects can commit before CDC publishes their last History; lag alone is insufficient.
				raw, err := f.ck.Query(context.Background(), "SELECT count() FROM "+f.name+"_analytics_v1.ticket_states FORMAT TabSeparated")
				if err != nil || strings.TrimSpace(string(raw)) != fmt.Sprint(roots+effectsExpected) {
					return false
				}
				for _, component := range []string{"es", "ck", "auto"} {
					if component == "auto" && mode == "disabled" {
						continue
					}
					progress, e := f.queue.Progress(context.Background(), component)
					if e != nil {
						return false
					}
					for _, p := range progress {
						if p.Lag != 0 {
							return false
						}
					}
				}
				return true
			})
			ended := time.Now()
			afterPools := map[string]sql.DBStats{"http": f.db.Stats(), "pipeline": pipelineDB.Stats(), "auto": autoDB.Stats()}
			close(stopSample)
			<-sampleDone
			digestsAfter := m6Digests(t, admin, f.name)
			sqlObservation := m6SQLLog(t, admin, f.name, started.UTC(), ended.UTC(), threadIDs)
			binlogAfter := m6LogHead(t, admin)
			ends, err := f.queue.Admin.ListEndOffsets(context.Background(), f.queue.Topic)
			if err != nil {
				t.Fatal(err)
			}
			if autoCancel != nil {
				autoCancel()
				select {
				case <-autoDone:
					autoDone = make(chan error, 1)
					autoDone <- nil
				case <-time.After(6 * time.Second):
					t.Fatal("Auto stop")
				}
			}
			f.stopCapture(t)
			f.stopConsumer(t)
			f.stopCK(t)
			deltas := []m6Digest{}
			sqlTotal, sqlReads, sqlWrites, sqlCommits := int64(0), int64(0), int64(0), int64(0)
			for key, d := range digestsAfter {
				d.Count -= digestsBefore[key].Count
				if d.Count <= 0 {
					continue
				}
				deltas = append(deltas, d)
				sqlTotal += d.Count
				upper := strings.ToUpper(d.SQL)
				switch {
				case strings.HasPrefix(upper, "SELECT"):
					sqlReads += d.Count
				case strings.HasPrefix(upper, "INSERT"), strings.HasPrefix(upper, "UPDATE"), strings.HasPrefix(upper, "DELETE"):
					sqlWrites += d.Count
				case strings.HasPrefix(upper, "COMMIT"):
					sqlCommits += d.Count
				}
			}
			sort.Slice(deltas, func(i, j int) bool { return deltas[i].SQL < deltas[j].SQL })
			kafkaMessages, kafkaBytes, markers := 0, 0, 0
			businessMessages := 0
			events := []syncpipe.Event{}
			for p, end := range ends[f.queue.Topic] {
				begin := starts[f.queue.Topic][p].Offset
				for offset := begin; offset < end.Offset; offset++ {
					ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					body, e := f.queue.ReadRecord(ctx, syncpipe.RecordRef{Topic: f.queue.Topic, Partition: p, Offset: offset})
					cancel()
					if e != nil {
						t.Fatal(e)
					}
					kafkaMessages++
					kafkaBytes += len(body)
					var event syncpipe.Event
					if e = json.Unmarshal(body, &event); e != nil {
						t.Fatal(e)
					}
					if event.IsWatermark() {
						markers++
					} else {
						businessMessages++
						events = append(events, event)
					}
				}
			}
			if businessMessages != roots+effectsExpected {
				t.Fatal("unexpected business event amplification", businessMessages, roots, effectsExpected)
			}
			effects := int64(0)
			if err = f.db.QueryRow("SELECT COUNT(*) FROM auto_event_receipts WHERE JSON_UNQUOTE(JSON_EXTRACT(result,'$.state'))='applied'").Scan(&effects); err != nil || effects != int64(effectsExpected) {
				t.Fatal(effects, err)
			}
			finals := []ticket.Detail{}
			for _, item := range made {
				d, e := f.service.Detail(context.Background(), 5, item.ID)
				if e != nil || d.Ticket.Version != targetVersion || len(d.History) != int(targetVersion) {
					t.Fatal(d, e)
				}
				if mode != "disabled" && (len(d.Comments) != 1 || d.Ticket.AssigneeID == nil || *d.Ticket.AssigneeID != 3) {
					t.Fatal(d)
				}
				finals = append(finals, d)
			}
			var delays []float64
			rows, err := f.db.Query("SELECT TIMESTAMPDIFF(MICROSECOND,t.created_at,MAX(r.created_at))/1000 FROM tickets t JOIN auto_event_receipts r ON r.organization_id=t.organization_id AND r.ticket_id=t.id GROUP BY t.id,t.created_at")
			if err != nil {
				t.Fatal(err)
			}
			for rows.Next() {
				var d float64
				if err = rows.Scan(&d); err != nil {
					t.Fatal(err)
				}
				delays = append(delays, d)
			}
			rows.Close()
			facts := f.ckSQL(t, "SELECT count() FROM "+f.name+"_analytics_v1.ticket_events FORMAT TabSeparated")
			states := f.ckSQL(t, "SELECT count() FROM "+f.name+"_analytics_v1.ticket_states FORMAT TabSeparated")
			expected := fmt.Sprint(roots + effectsExpected)
			if facts != expected || states != expected {
				t.Fatal("CK fact/state mismatch", facts, states, expected)
			}
			window := analytics.Request{Start: time.Now().In(analytics.Shanghai).Format("2006-01-02"), End: time.Now().In(analytics.Shanghai).AddDate(0, 0, 1).Format("2006-01-02")}
			metricResult, err := f.analysis.Query(context.Background(), 5, window)
			metrics := metricResult.Overview
			if err != nil || metrics.Created != roots || metrics.Backlog != roots || metrics.FirstResolved != 0 {
				t.Fatal(metrics, err)
			}
			esAttempts, ckAttempts := int64(0), int64(0)
			f.db.QueryRow("SELECT COALESCE(SUM(attempts),0) FROM sync_kafka_es_deliveries WHERE ticket_id IS NOT NULL").Scan(&esAttempts)
			f.db.QueryRow("SELECT COALESCE(SUM(attempts),0) FROM sync_kafka_ck_deliveries WHERE ticket_id IS NOT NULL").Scan(&ckAttempts)
			groupProgress := map[string]any{}
			for _, component := range []string{"es", "ck", "auto"} {
				if component == "auto" && mode == "disabled" {
					continue
				}
				progress, e := f.queue.Progress(context.Background(), component)
				if e != nil {
					t.Fatal(e)
				}
				groupProgress[component] = progress
			}
			redisCalls, redisNS := int64(0), int64(0)
			if quota != nil {
				redisCalls = quota.Calls.Load()
				redisNS = quota.Nanos.Load()
			}
			poolWaits := map[string]any{}
			for name, after := range afterPools {
				before := beforePools[name]
				poolWaits[name] = map[string]any{"before": before, "after": after, "wait_count_delta": after.WaitCount - before.WaitCount, "wait_ms_delta": float64(after.WaitDuration-before.WaitDuration) / float64(time.Millisecond)}
			}
			evidence := map[string]any{"mode": mode, "roots": roots, "planned_interval_ms": 50, "started": started.UTC(), "ended": ended.UTC(), "duration_ms": ended.Sub(started).Seconds() * 1000, "http_create_ms": m6Percentiles(httpMS), "http_samples": requests, "search_first_seen_ms": m6Percentiles(firstSeenMS), "search_polls": polls, "auto_complete_ms": m6Percentiles(delays), "actual_effects": effects, "business_event_multiplier": float64(businessMessages) / roots, "sql": map[string]any{"total_statements": sqlTotal, "reads": sqlReads, "writes": sqlWrites, "explicit_commits_including_read_snapshots": sqlCommits, "digests": deltas, "observer_reads_included": true}, "binlog": m6LogDelta(t, admin, f.name, binlogBefore, binlogAfter), "kafka": map[string]any{"messages": kafkaMessages, "business_messages": businessMessages, "watermark_messages": markers, "payload_bytes": kafkaBytes, "groups": groupProgress, "events": events}, "es_put_attempts": esAttempts, "ck_fact_rows": facts, "ck_state_rows": states, "ck_write_attempts": ckAttempts, "ck_overview": metrics, "redis_calls": redisCalls, "redis_mean_ms": float64(redisNS) / float64(max(redisCalls, 1)) / 1e6, "quota_deferred_attempts": max(redisCalls-effects, 0), "pool_waits": poolWaits, "pool_samples": poolSamples, "final_records": finals, "repeat_count": 1, "scope": "owned single component instances; real HTTP, Binlog/Kafka/ES/CK/Redis; in-process Go workers with independent Auto/API pools, shared pipeline pool; race instrumentation; no peak-capacity claim"}
			evidence["sql"] = sqlObservation
			evidence["partial_sql_digests"] = map[string]any{"digests": deltas, "limitation": "server digest table omits prepared executions here; only general log is complete"}
			m6evidence(t, f.m2fixture, "bounded-fullchain", evidence)
		})
	}
}
