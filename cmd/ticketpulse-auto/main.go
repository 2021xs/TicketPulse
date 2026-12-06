package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"github.com/go-sql-driver/mysql"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/flowlimit"
	"ticketpulse/internal/mysqlstore"
	"ticketpulse/internal/projection"
	"ticketpulse/internal/syncpipe"
	"time"
)

func main() {
	if err := run(); err != nil {
		slog.Error("Auto stopped", "error", err)
		os.Exit(1)
	}
}
func run() error {
	mode := flag.String("mode", "run", "migrate, configure, show, receipt, status, isolation, replay or run")
	user := flag.Int64("user", 0, "server-resolved manager account for local control CLI")
	org := flag.Int64("organization", 1, "organization for diagnostics")
	id := flag.Int64("ticket", 0, "input ticket")
	version := flag.Int64("version", 0, "input version")
	partition := flag.Int("partition", -1, "isolated Kafka partition")
	offset := flag.Int64("offset", -1, "isolated Kafka record offset")
	file := flag.String("config", "", "JSON rule configuration file")
	depth := flag.Int("max-depth", 8, "maximum causal path (1..16)")
	bytes := flag.Int("max-cause-bytes", 2048, "causal payload bound (512..4096)")
	inflight := flag.Int("inflight", 2, "maximum local business transactions (1..16)")
	limiter := flag.String("limiter", "token", "token (default), gcra, local, or none (controlled comparison)")
	rate := flag.Float64("global-rate", 20, "global weighted attempts per second")
	burst := flag.Int64("global-burst", 10, "global weighted burst")
	orgRate := flag.Float64("org-rate", 10, "organization weighted attempts per second")
	orgBurst := flag.Int64("org-burst", 5, "organization weighted burst")
	namespace := flag.String("quota-namespace", "ticketpulse-auto", "shared namespace; same across all Auto instances")
	retryBudget := flag.Duration("retry-budget", 30*time.Second, "cumulative retry budget per input; exhaustion stops without offset commit (1s..5m)")
	flag.Parse()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	dsn := os.Getenv("TICKETPULSE_AUTO_DSN")
	if dsn == "" {
		dsn = os.Getenv("TICKETPULSE_DSN")
	}
	db, err := mysqlstore.Open(ctx, dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	store := mysqlstore.New(db)
	if *mode == "migrate" {
		if err = store.InstallAutomation(ctx); err != nil {
			return err
		}
		if err = store.InstallNotifications(ctx); err != nil {
			return err
		}
		gate, err := projection.ReadGate(ctx, db)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(map[string]any{"installed": true, "gate": gate, "next": "replace all API writers before explicit resume"})
	}
	if err = store.DetectAutomation(ctx); err != nil {
		return err
	}
	if !store.AutomationInstalled() {
		return fmt.Errorf("M6 migration required")
	}
	emit := func(v any) error { return json.NewEncoder(os.Stdout).Encode(v) }
	switch *mode {
	case "configure":
		data, err := os.ReadFile(*file)
		if err != nil {
			return err
		}
		var r automation.SaveRequest
		if err = json.Unmarshal(data, &r); err != nil {
			return err
		}
		set, err := store.SaveAutomation(ctx, *user, r)
		if err != nil {
			return err
		}
		return emit(set)
	case "show":
		c, err := store.AutomationCatalog(ctx, *org)
		if err != nil {
			return err
		}
		return emit(c)
	case "receipt":
		r, err := store.AutomationReceipt(ctx, *org, *id, *version)
		if err != nil {
			return err
		}
		return emit(r)
	case "run", "status", "isolation", "replay":
		cfg, err := mysql.ParseDSN(dsn)
		if err != nil {
			return err
		}
		q, err := syncpipe.ConnectQueue(os.Getenv("TICKETPULSE_KAFKA_BROKERS"), cfg.DBName)
		if err != nil {
			return err
		}
		defer q.Close()
		state := &syncpipe.StateStore{DB: db, Schema: cfg.DBName}
		if err = state.VerifyExistingQueue(ctx, q); err != nil {
			return err
		}
		if *mode == "status" {
			progress, err := q.Progress(ctx, "auto")
			if err != nil {
				return err
			}
			var applied, skipped, isolated int64
			if err = db.QueryRowContext(ctx, "SELECT COALESCE(SUM(JSON_UNQUOTE(JSON_EXTRACT(result,'$.state'))='applied'),0),COALESCE(SUM(JSON_UNQUOTE(JSON_EXTRACT(result,'$.state'))='skipped'),0) FROM auto_event_receipts").Scan(&applied, &skipped); err != nil {
				return err
			}
			if err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM auto_isolations").Scan(&isolated); err != nil {
				return err
			}
			return emit(map[string]any{"progress": progress, "applied_receipts": applied, "skipped_receipts": skipped, "isolations": isolated})
		}
		if *mode == "isolation" || *mode == "replay" {
			if *partition < 0 || *partition >= int(q.Partitions) || *offset < 0 {
				return fmt.Errorf("isolation/replay requires valid -partition and -offset")
			}
			var topicID string
			if err = db.QueryRowContext(ctx, "SELECT topic_id FROM sync_kafka_pipeline WHERE pipeline_name='tickets-v1'").Scan(&topicID); err != nil {
				return err
			}
			r, err := store.AutomationIsolation(ctx, topicID, int32(*partition), *offset)
			if err != nil {
				return err
			}
			if *mode == "isolation" {
				return emit(map[string]any{"isolation": r, "payload_bytes": len(r.Payload), "payload_sha256": fmt.Sprintf("%x", sha256.Sum256(r.Payload))})
			}
			// Original body and business identity stay immutable; only delivery offset changes.
			ref, err := q.PublishBytes(ctx, r.Payload, fmt.Sprintf("auto-replay:%d:%d", *partition, *offset))
			if err != nil {
				return err
			}
			details, _ := json.Marshal(map[string]any{"original": r, "recovery": ref})
			if _, err = db.ExecContext(ctx, "INSERT INTO sync_projection_control_log(operation,reference_id,details,occurred_at) VALUES('auto_isolation_replay',?,?,UTC_TIMESTAMP(6))", fmt.Sprintf("%d:%d", *partition, *offset), details); err != nil {
				return fmt.Errorf("replay published but audit unknown; repeated replay remains business-idempotent: %w", err)
			}
			return emit(map[string]any{"original": r, "recovery": ref})
		}
		c := syncpipe.AutoConsumer{Store: store, State: state, Queue: q, Depth: *depth, MaxCauseBytes: *bytes, Inflight: *inflight, RetryBudget: *retryBudget}
		config := flowlimit.Config{Global: flowlimit.Limit{Rate: *rate, Burst: *burst}, Organization: flowlimit.Limit{Rate: *orgRate, Burst: *orgBurst}, Prefix: *namespace, Algorithm: *limiter}
		if *limiter == "local" {
			l, e := flowlimit.NewLocal(config)
			if e != nil {
				return e
			}
			c.Quota = l
		} else if *limiter != "none" {
			address := os.Getenv("TICKETPULSE_REDIS_ADDR")
			if address == "" {
				return fmt.Errorf("Redis address required for shared quota; no automatic fail-open")
			}
			l, e := flowlimit.NewRedis(address, os.Getenv("TICKETPULSE_REDIS_PASSWORD"), config)
			if e != nil {
				return e
			}
			defer l.Close()
			if e = l.Client.Ping(ctx).Err(); e != nil {
				return fmt.Errorf("Redis quota unavailable")
			}
			c.Quota = l
		}
		return c.Run(ctx)
	default:
		return fmt.Errorf("unsupported Auto mode")
	}
}
