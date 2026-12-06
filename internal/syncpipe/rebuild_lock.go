package syncpipe

import (
	"context"
	"database/sql"
	"fmt"
	"ticketpulse/internal/projection"
	"time"
)

// A connection-owned job lock replaces target-owner metadata. All durable job
// mutations use this same pinned connection, so KILL/restart cannot leave an old
// worker updating progress through an unrelated pool connection.
type rebuildLock struct {
	conn *sql.Conn
	name string
	id   int64
}

func (l *rebuildLock) check(ctx context.Context) error {
	var current, owner int64
	if err := l.conn.QueryRowContext(ctx, "SELECT CONNECTION_ID(),COALESCE(IS_USED_LOCK(?),0)", l.name).Scan(&current, &owner); err != nil {
		return fmt.Errorf("REBUILD_JOB_LOCK_LOST: %w", err)
	}
	if current != l.id || owner != l.id {
		return fmt.Errorf("REBUILD_JOB_LOCK_LOST: connection/owner changed")
	}
	return nil
}
func (r *Rebuilder) lock(ctx context.Context, id string) (func(), error) {
	if err := projection.RejectRetiredState(ctx, r.Store.DB); err != nil {
		return nil, err
	}
	conn, err := r.Store.DB.Conn(ctx)
	if err != nil {
		return nil, err
	}
	name := r.lockName(id)
	var acquired int
	if err = conn.QueryRowContext(ctx, "SELECT GET_LOCK(?,0)", name).Scan(&acquired); err != nil || acquired != 1 {
		conn.Close()
		return nil, fmt.Errorf("rebuild job already running or lock unavailable: %v", err)
	}
	var cid int64
	if err = conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&cid); err != nil {
		conn.Close()
		return nil, err
	}
	lock := &rebuildLock{conn: conn, name: name, id: cid}
	r.jobLock = lock
	return func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, _ = conn.ExecContext(cleanup, "SELECT RELEASE_LOCK(?)", name)
		_ = conn.Close()
		r.jobLock = nil
	}, nil
}
func (r *Rebuilder) controlExec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	// Create records a new unique job before Run owns a lock.
	if r.jobLock == nil {
		return r.Store.DB.ExecContext(ctx, query, args...)
	}
	if err := r.jobLock.check(ctx); err != nil {
		return nil, err
	}
	return r.jobLock.conn.ExecContext(ctx, query, args...)
}
func (r *Rebuilder) controlBegin(ctx context.Context, options *sql.TxOptions) (*sql.Tx, error) {
	if r.jobLock == nil {
		return nil, fmt.Errorf("rebuild mutation requires the job lock")
	}
	if err := r.jobLock.check(ctx); err != nil {
		return nil, err
	}
	return r.jobLock.conn.BeginTx(ctx, options)
}
