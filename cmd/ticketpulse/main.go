package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"
	"ticketpulse/internal/analytics"
	"ticketpulse/internal/config"
	"ticketpulse/internal/httpapi"
	"ticketpulse/internal/mysqlstore"
	"ticketpulse/internal/projection"
	"ticketpulse/internal/search"
	"ticketpulse/internal/syncpipe"
	"ticketpulse/internal/ticket"
)

func main() {
	if err := run(); err != nil {
		slog.Error("TicketPulse stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	listen := flag.String("listen", "127.0.0.1:18080", "HTTP listen address")
	routingPath := flag.String("routing", "configs/local.json", "static routing policy")
	sessionTTL := flag.Duration("session-ttl", 8*time.Hour, "absolute cookie session lifetime (1s to 24h)")
	secureCookies := flag.Bool("secure-cookies", false, "require HTTPS for session cookies")
	shutdownTimeout := flag.Duration("shutdown-timeout", 5*time.Second, "bounded shutdown wait (100ms to 30s); timeout closes remaining connections")
	flag.Parse()
	if os.Getenv("TICKETPULSE_TARGET_VERSION") != "" {
		return fmt.Errorf("managed target configuration is retired")
	}
	if *sessionTTL < time.Second || *sessionTTL > 24*time.Hour {
		return fmt.Errorf("session-ttl must be between 1s and 24h")
	}
	if *shutdownTimeout < 100*time.Millisecond || *shutdownTimeout > 30*time.Second {
		return fmt.Errorf("invalid shutdown timeout")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, err := mysqlstore.Open(ctx, os.Getenv("TICKETPULSE_DSN"))
	if err != nil {
		return err
	}
	defer db.Close()
	if err := projection.RejectRetiredState(ctx, db); err != nil {
		return err
	}
	routing, err := config.LoadRouting(*routingPath)
	if err != nil {
		return err
	}
	store := mysqlstore.New(db)
	if err := store.DetectAutomation(ctx); err != nil {
		return err
	}
	if os.Getenv("TICKETPULSE_REQUIRE_WRITE_GATE") == "true" {
		store.RequireBusinessGate()
		if _, err := projection.ReadGate(ctx, db); err != nil {
			return err
		}
	}
	service, err := ticket.NewService(store, routing)
	if err != nil {
		return err
	}
	options := httpapi.Options{SessionTTL: *sessionTTL, SecureCookies: *secureCookies}
	if store.AutomationInstalled() {
		options.Automation = store
		options.AutomationRecords = store
	}
	if store.NotificationsInstalled() {
		options.Notifications = store
	}
	options.Readiness = db.PingContext
	if endpoint := os.Getenv("TICKETPULSE_CK_URL"); endpoint != "" {
		ck, err := analytics.NewClickHouse(endpoint, os.Getenv("TICKETPULSE_CK_DATABASE"))
		if err != nil {
			return err
		}
		cfg, err := mysql.ParseDSN(os.Getenv("TICKETPULSE_DSN"))
		if err != nil {
			return err
		}
		queue, err := syncpipe.ConnectStatusQueue(os.Getenv("TICKETPULSE_KAFKA_BROKERS"), cfg.DBName)
		if err != nil {
			return err
		}
		defer queue.Close()
		options.Analytics = &analytics.Service{Auth: store, CK: ck, Status: &syncpipe.AnalysisStatus{Store: &syncpipe.StateStore{DB: db, Schema: cfg.DBName}, Queue: queue}}
	}
	if endpoint := os.Getenv("TICKETPULSE_ES_URL"); endpoint != "" {
		es, err := search.NewElasticsearch(endpoint, os.Getenv("TICKETPULSE_SEARCH_INDEX"))
		if err != nil {
			return err
		}
		key := make([]byte, 32)
		if configured := os.Getenv("TICKETPULSE_CURSOR_KEY"); configured != "" {
			key, err = hex.DecodeString(configured)
			if err != nil || len(key) != 32 {
				return fmt.Errorf("TICKETPULSE_CURSOR_KEY must be 64 hex characters")
			}
		} else {
			if _, err := rand.Read(key); err != nil {
				return err
			}
		}
		options.Search, err = search.NewService(store, es, store, key)
		if err != nil {
			return err
		}
		options.SearchOptions = store
	}
	handler := httpapi.NewWithOptions(service, store, slog.Default(), options)
	server := &http.Server{Addr: *listen, Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 << 10}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	slog.Info("TicketPulse listening", "address", *listen)
	select {
	case err := <-done:
		return err
	case <-ctx.Done():

		shutdown, cancel := context.WithTimeout(context.Background(), *shutdownTimeout)
		defer cancel()
		err := server.Shutdown(shutdown)
		if err != nil {
			_ = server.Close()
		}

		return err
	}
}
