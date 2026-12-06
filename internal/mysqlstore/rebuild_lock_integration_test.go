//go:build integration && m2 && m3 && m4 && m6

package mysqlstore_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"
	"ticketpulse/internal/analytics"
	"ticketpulse/internal/syncpipe"
	"time"
)

func TestSlimKilledJobLockCannotOverwriteResumedProgress(t *testing.T) {
	f := newM3(t)
	for i := 0; i < 3; i++ {
		f.create(t, 1, request(fmt.Sprintf("slim-lock-%d", i)))
	}
	f.startCapture(t)
	if err := syncpipe.EnsureRebuildSchema(context.Background(), f.db); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	first := &syncpipe.Rebuilder{Store: f.state, Queue: f.queue, ESURL: f.es.Endpoint(), CKURL: f.ck.Endpoint(), CatchupTimeout: 15 * time.Second}
	job, err := first.Create(ctx, syncpipe.RebuildOptions{ID: "slim_job_lock", Target: "both", BatchSize: 1, OrganizationID: 1, MetricsRequest: analytics.Request{Start: "2026-12-01", End: "2026-12-07"}})
	if err != nil {
		t.Fatal(err)
	}
	killed := make(chan struct{})
	releaseOld := make(chan struct{})
	oldDone := make(chan error, 1)
	first.AfterBatch = func(j syncpipe.RebuildJob) error {
		if j.Applied != 1 {
			return nil
		}
		key := fmt.Sprintf("%x", sha256.Sum256([]byte(f.name+":"+job.ID)))[:32]
		var cid int64
		if err := f.db.QueryRowContext(ctx, "SELECT COALESCE(IS_USED_LOCK(?),0)", "tp:rebuild:"+key).Scan(&cid); err != nil || cid <= 0 {
			return fmt.Errorf("owned job lock unavailable: %v", err)
		}
		var schema string
		if err := f.db.QueryRowContext(ctx, "SELECT DB FROM information_schema.processlist WHERE ID=?", cid).Scan(&schema); err != nil || schema != f.name {
			return fmt.Errorf("refuse to kill an unowned connection: %v", err)
		}
		if _, err := f.db.ExecContext(ctx, fmt.Sprintf("KILL CONNECTION %d", cid)); err != nil {
			return err
		}
		close(killed)
		select {
		case <-releaseOld:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	go func() { _, err := first.Run(ctx, job.ID); oldDone <- err }()
	select {
	case <-killed:
	case err := <-oldDone:
		t.Fatal("old worker exited before injected lock loss", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	second := &syncpipe.Rebuilder{Store: f.state, Queue: f.queue, ESURL: f.es.Endpoint(), CKURL: f.ck.Endpoint(), CatchupTimeout: 15 * time.Second}
	completed, resumeErr := second.Run(ctx, job.ID)
	close(releaseOld)
	if resumeErr != nil {
		t.Fatal("fresh owner could not recover original job", resumeErr)
	}
	if completed.Status != "completed" || completed.Applied != completed.Total {
		t.Fatal("resume did not complete", completed)
	}
	select {
	case err := <-oldDone:
		if err == nil || !strings.Contains(err.Error(), "REBUILD_JOB_LOCK_LOST") {
			t.Fatal("old owner was not rejected", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	after, err := second.Status(ctx, job.ID)
	if err != nil || after.Status != "completed" || after.Applied != completed.Applied {
		t.Fatal("old owner overwrote completion/progress", after, err)
	}
	m6evidence(t, f.m2fixture, "job-lock-loss", map[string]any{"old_owner_refused": true, "resumed_completed": true, "applied": after.Applied, "total": after.Total})
}
