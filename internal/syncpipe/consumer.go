package syncpipe

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/twmb/franz-go/pkg/kgo"

	"ticketpulse/internal/search"
	"ticketpulse/internal/syncpipe/linkerrors"
	"time"
)

type Consumer struct {
	Store           *StateStore
	Queue           *Queue
	ES              *search.Elasticsearch
	RedeliveryDelay time.Duration
}

func (c *Consumer) Run(ctx context.Context) (err error) {
	store := c.Store

	defer func() {
		shutdown, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		state := "stopped"
		if err != nil && ctx.Err() == nil {
			state = "failed"
		}
		_ = store.Heartbeat(shutdown, "es", state, nil, err)
	}()

	if err := store.VerifyQueue(ctx, c.Queue); err != nil {
		return err
	}

	if err := c.ES.EnsureIndex(ctx); err != nil {
		return err
	}

	workQueue := *c.Queue

	if err := store.Heartbeat(ctx, "es", "running", nil, nil); err != nil {
		return err
	}
	stop := store.KeepAlive(ctx, "es")
	defer stop()
	return workQueue.Consume(ctx, "es", c.RedeliveryDelay, func(ctx context.Context, record *kgo.Record) error {

		ref := Reference(record)
		var event Event
		problem := json.Unmarshal(record.Value, &event)
		if problem == nil {
			problem = event.Validate()
		}

		if problem != nil {
			if err := store.Delivery(ctx, ref, event, "isolated", 1, fmt.Errorf("invalid event: %w", problem), record.Value); err != nil {
				return err
			}
			_ = store.Heartbeat(ctx, "es", "degraded", nil, problem)
			return nil
		}
		if event.IsWatermark() {
			if err := store.ApplyWatermark(ctx, "es", ref, event); err != nil {
				return err
			}
			return store.Delivery(ctx, ref, event, "applied", 1, nil, nil)
		}
		duplicate := false
		problem = Retry(ctx, RetryPolicy{MaxAttempts: 3, BaseBackoff: 100 * time.Millisecond}, func() error {
			if err := store.Delivery(ctx, ref, event, "processing", 1, nil, nil); err != nil {
				return linkerrors.System("progress_write", err)
			}

			old, err := c.ES.Put(ctx, event.Document)
			duplicate = old
			if err == nil {
				return nil
			}
			var write *search.WriteError
			if errors.As(err, &write) && write.Permanent() {
				return linkerrors.Permanent("es_projection", err)
			}
			return linkerrors.Transient("es_unavailable", err)
		}, nil)
		if problem != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if linkerrors.IsPermanent(problem) {
				if err := store.Delivery(ctx, ref, event, "isolated", 0, problem, record.Value); err != nil {
					return err
				}
				_ = store.Heartbeat(ctx, "es", "degraded", nil, problem)
				return nil
			}
			if err := store.Delivery(ctx, ref, event, "retrying", 0, problem, nil); err != nil {
				return err
			}
			_ = store.Heartbeat(ctx, "es", "retrying", nil, problem)
			return problem
		}
		state := "applied"
		if duplicate {
			state = "duplicate_or_old"
		}
		if err := store.Delivery(ctx, ref, event, state, 0, nil, nil); err != nil {
			return err
		}
		if err := store.FinishRecoveries(ctx, ref); err != nil {
			return err
		}
		return store.Heartbeat(ctx, "es", "running", &event.EventAt, nil)
	})
}
