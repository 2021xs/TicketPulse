package syncpipe

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"time"
)

func (r *Rebuilder) lockName(id string) string {
	key := fmt.Sprintf("%x", sha256.Sum256([]byte(r.Store.Schema+":"+id)))[:32]
	return "tp:rebuild:" + key
}
func (r *Rebuilder) Check(ctx context.Context, id string) (report ReconcileReport, err error) {
	operation := *r
	operation.jobLock = nil

	r = &operation
	release, err := r.lock(ctx, id)
	if err != nil {
		return report, err
	}
	defer release()
	return r.checkLocked(ctx, id)
}

// The caller retains one named-lock connection through final reconciliation.
func (r *Rebuilder) checkLocked(ctx context.Context, id string) (report ReconcileReport, err error) {
	j, err := r.Status(ctx, id)
	if err != nil {
		return report, err
	}

	defer func() {
		if err != nil {
			save, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			status := "failed"
			if ctx.Err() != nil {
				status = "interrupted"
			}
			_ = r.state(save, id, status, "reconcile", err)
		}
	}()
	if j.Applied != j.Total || j.SourceSHA256 == "" {
		return report, fmt.Errorf("check requires the entire frozen snapshot applied")
	}
	es, ck, err := r.targets(ctx, &j)
	if err != nil {
		return report, err
	}
	timeout := r.CatchupTimeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	checkCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	report, err = Reconcile(checkCtx, r.Store, nil, es, ck, ReconcileOptions{ObservePage: r.ObservePage, BatchSize: j.Options.BatchSize, MetricsOrganizationID: j.Options.OrganizationID, MetricsRequest: j.Options.MetricsRequest, ConfirmSourceBoundary: func(boundary context.Context) error { return r.catchup(boundary, &j, es, ck, false) }})
	data, _ := json.Marshal(report)
	saveCtx, saveCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer saveCancel()
	if _, saveErr := r.controlExec(saveCtx, `UPDATE sync_rebuild_jobs SET report=?,updated_at=UTC_TIMESTAMP(6) WHERE job_id=?`, data, id); saveErr != nil {
		return report, saveErr
	}
	if err != nil {
		return report, err
	}
	if report.State != ReconcileConsistent {
		_ = r.state(ctx, id, "checking", "reconcile", nil)
		return report, fmt.Errorf("reconciliation state: %s", report.State)
	}
	return report, r.state(ctx, id, "completed", "completed", nil)
}
