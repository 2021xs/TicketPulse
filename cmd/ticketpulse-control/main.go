// Operator-only durable business maintenance. Projection handoff and read
// switching are retired; no HTTP maintenance endpoint is provided.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"github.com/go-sql-driver/mysql"
	"os"
	"os/signal"
	"syscall"
	"ticketpulse/internal/mysqlstore"
	"ticketpulse/internal/projection"
	"time"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "TicketPulse control:", err)
		os.Exit(1)
	}
}
func run() error {
	mode := flag.String("mode", "status", "migrate, status, freeze, resume")
	reason := flag.String("reason", "", "business freeze reason")
	id := flag.String("freeze-id", "", "exact durable freeze ID required to resume")
	wait := flag.Duration("wait", 30*time.Second, "bounded operation timeout (>0 to 5m)")
	flag.Parse()
	if *wait <= 0 || *wait > 5*time.Minute {
		return fmt.Errorf("invalid maintenance timeout")
	}
	if os.Getenv("TICKETPULSE_TARGET_VERSION") != "" {
		return fmt.Errorf("managed target configuration is retired")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *wait)
	defer cancel()
	dsn := os.Getenv("TICKETPULSE_CONTROL_DSN")
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || cfg.DBName == "" {
		return fmt.Errorf("TICKETPULSE_CONTROL_DSN with source schema required")
	}
	db, err := mysqlstore.Open(ctx, dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	if err = projection.RejectRetiredState(ctx, db); err != nil {
		return err
	}
	var result any
	switch *mode {
	case "migrate":
		if err = projection.EnsureSchema(ctx, db); err == nil {
			result, err = projection.ReadGate(ctx, db)
		}
	case "status":
		result, err = projection.ReadGate(ctx, db)
	case "freeze":
		result, err = projection.Freeze(ctx, db, *reason)
	case "resume":
		result, err = projection.Resume(ctx, db, *id)
	default:
		return fmt.Errorf("unsupported maintenance mode; candidate handoff/read switching are retired")
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}
