package syncpipe

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/twmb/franz-go/pkg/kgo"
	"log/slog"
	"math/rand/v2"
	"reflect"
	"sync"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/causal"
	"ticketpulse/internal/flowlimit"
	"ticketpulse/internal/mysqlstore"
	"ticketpulse/internal/projection"
	"ticketpulse/internal/syncpipe/linkerrors"
	"time"
)

type AutoQuota interface {
	Allow(context.Context, int64, int64) (bool, time.Duration, error)
}
type AutoConsumer struct {
	Store         *mysqlstore.Store
	State         *StateStore
	Queue         *Queue
	Depth         int
	MaxCauseBytes int
	Inflight      int
	Quota         AutoQuota
	Log           *slog.Logger
	Hooks         *mysqlstore.AutoHooks
	Observe       func(Event, automation.Receipt) error
	mu            sync.Mutex
	sets          map[string]automation.RuleSet
	slots         chan struct{}
	topicID       string
	sourceID      string
	RetryBudget   time.Duration
	pending       map[int32]autoPending
}
type autoPending struct {
	offset int64
	since  time.Time
}
type autoRetry struct {
	after time.Duration
	err   error
}

func (e *autoRetry) Error() string             { return e.err.Error() }
func (e *autoRetry) Unwrap() error             { return e.err }
func (e *autoRetry) RetryAfter() time.Duration { return e.after }
func (c *AutoConsumer) Init(ctx context.Context) error {
	if c.Quota == nil {
		return fmt.Errorf("AUTO_SHARED_QUOTA_REQUIRED")
	}
	if c.Depth == 0 {
		c.Depth = 8
	}
	if c.MaxCauseBytes == 0 {
		c.MaxCauseBytes = 2048
	}
	if c.Inflight == 0 {
		c.Inflight = 2
	}
	if c.RetryBudget == 0 {
		c.RetryBudget = 30 * time.Second
	}
	if c.RetryBudget < time.Second || c.RetryBudget > 5*time.Minute {
		return fmt.Errorf("invalid Auto cumulative retry budget")
	}
	c.pending = map[int32]autoPending{}
	if c.Depth < 1 || c.Depth > causal.HardDepth || c.MaxCauseBytes < 512 || c.MaxCauseBytes > causal.HardBytes || c.Inflight < 1 || c.Inflight > 16 {
		return fmt.Errorf("invalid Auto bounds")
	}
	if err := projection.RejectRetiredState(ctx, c.State.DB); err != nil {
		return err
	}
	if !c.Store.AutomationInstalled() {
		return fmt.Errorf("M6 migration required")
	}
	if err := c.State.VerifyExistingQueue(ctx, c.Queue); err != nil {
		return err
	}
	cp, err := c.State.Checkpoint(ctx)
	if err != nil || !cp.BootstrapComplete {
		return fmt.Errorf("Auto requires initialized CDC: %v", err)
	}
	c.sourceID = cp.ServerUUID
	var actualUUID string
	if err = c.State.DB.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&actualUUID); err != nil || actualUUID != c.sourceID {
		return fmt.Errorf("Auto source differs from saved CDC identity")
	}
	if _, err = c.Queue.Progress(ctx, "auto"); err != nil {
		return err
	}
	if err = c.State.DB.QueryRowContext(ctx, "SELECT topic_id FROM sync_kafka_pipeline WHERE pipeline_name='tickets-v1'").Scan(&c.topicID); err != nil {
		return err
	}
	c.sets = map[string]automation.RuleSet{}
	c.slots = make(chan struct{}, c.Inflight)
	if c.Log == nil {
		c.Log = slog.Default()
	}
	return nil
}
func (c *AutoConsumer) Run(ctx context.Context) error {
	if err := c.Init(ctx); err != nil {
		return err
	}
	return c.Queue.Consume(ctx, "auto", 100*time.Millisecond, c.Process)
}
func (c *AutoConsumer) ruleSet(ctx context.Context, org, rev int64) (automation.RuleSet, error) {
	key := fmt.Sprintf("%d:%d", org, rev)
	c.mu.Lock()
	set, ok := c.sets[key]
	c.mu.Unlock()
	if ok {
		return set, nil
	}
	loaded, err := c.Store.AutomationRuleSet(ctx, org, rev)
	if err != nil {
		return loaded, err
	}
	c.mu.Lock()
	if len(c.sets) >= 64 {
		for k := range c.sets {
			delete(c.sets, k)
			break
		}
	}
	c.sets[key] = loaded
	c.mu.Unlock()
	return loaded, nil
}
func (c *AutoConsumer) Process(ctx context.Context, r *kgo.Record) (err error) {
	if c.Quota == nil {
		return fmt.Errorf("AUTO_SHARED_QUOTA_REQUIRED")
	}
	c.mu.Lock()
	p, exists := c.pending[r.Partition]
	if !exists || p.offset != r.Offset {
		p = autoPending{r.Offset, time.Now()}
		c.pending[r.Partition] = p
	}
	expired := time.Since(p.since) > c.RetryBudget
	c.mu.Unlock()
	if expired {
		return fmt.Errorf("AUTO_RETRY_BUDGET_EXHAUSTED: input retained; operator restart required")
	}
	defer func() {
		if err == nil {
			c.mu.Lock()
			delete(c.pending, r.Partition)
			c.mu.Unlock()
		}
	}()
	var e Event
	isolate := func(reason string) error {
		return c.Store.AutomationIsolate(ctx, c.topicID, r.Partition, r.Offset, reason, r.Value)
	}
	if err := json.Unmarshal(r.Value, &e); err != nil {
		return isolate("invalid_json")
	}
	if err := e.Validate(); err != nil {
		return isolate("invalid_event")
	}
	if e.Source == "snapshot" || e.IsWatermark() {
		return nil
	}
	if e.Commit.ServerUUID != c.sourceID {
		return fmt.Errorf("AUTO_SOURCE_IDENTITY_CHANGED")
	}
	if e.History == nil {
		return isolate("history_missing")
	}
	h := *e.History
	if h.ID < 1 || h.OperatorID < 1 {
		return isolate("history_identity_invalid")
	}
	if h.Origin == "legacy" || h.Origin == "" {
		if h.Cause != nil {
			return isolate("legacy_cause_conflict")
		}
		catalog, err := c.Store.AutomationCatalog(ctx, e.Document.OrganizationID)
		if err != nil {
			return linkerrors.Transient("catalog_unavailable", err)
		}
		if h.ID > catalog.LegacyThrough {
			return isolate("new_legacy_history")
		}
		return nil
	}
	if h.Cause == nil || h.Origin != h.Cause.Origin || h.Cause.Validate(c.MaxCauseBytes) != nil {
		return isolate("causality_invalid")
	}
	if _, _, err := AnalysisProjection(e); err != nil {
		return isolate("history_mismatch")
	}
	s, d := h.After, e.Document
	if s.Title != d.Title || s.Description != d.Description || s.Category != d.Category || s.Priority != d.Priority || !reflect.DeepEqual(s.AssigneeID, d.AssigneeID) {
		return isolate("history_mismatch")
	}
	if h.Cause.Origin == "auto" && h.Cause.Path[len(h.Cause.Path)-1].TicketID != h.TicketID {
		return isolate("causal_target_mismatch")
	}
	org := e.Document.OrganizationID
	catalog, err := c.Store.AutomationCatalog(ctx, org)
	if err != nil {
		return linkerrors.Transient("catalog_unavailable", err)
	}
	if h.Cause.Origin == "user" && h.Cause.RootEventID != causal.Identity(catalog.Dataset, org, h.TicketID, h.Version) {
		return isolate("root_identity_invalid")
	}
	if h.Cause.Origin == "auto" {
		path := h.Cause.Path
		for _, step := range path {
			if step.TicketID != h.TicketID {
				return isolate("cross_ticket_not_supported")
			}
		}
		if h.Version <= int64(len(path)) || h.Cause.RootEventID != causal.Identity(catalog.Dataset, org, h.TicketID, h.Version-int64(len(path))) || h.Cause.ExecutionID != causal.Execution(catalog.Dataset, org, h.TicketID, h.Version-1, path[len(path)-1].RuleID) {
			return isolate("execution_identity_invalid")
		}
		if len(path) > 1 && h.Cause.ParentExecutionID != causal.Execution(catalog.Dataset, org, h.TicketID, h.Version-2, path[len(path)-2].RuleID) {
			return isolate("parent_identity_invalid")
		}
	}
	if h.Cause.RuleSetRevision == 0 {
		return nil
	}
	set, err := c.ruleSet(ctx, org, h.Cause.RuleSetRevision)
	if err != nil {
		return linkerrors.Transient("config_unavailable", err)
	}
	selected := set.Select(h)
	if len(selected.Matches) == 0 {
		return nil
	}
	if old, err := c.Store.AutomationReceipt(ctx, org, h.TicketID, h.Version); err != nil {
		return linkerrors.Transient("receipt_unavailable", err)
	} else if old != nil {
		return automation.VerifyReceipt(*old, automation.InputHash(catalog.Dataset, org, h))
	}
	// Refusal decisions are still terminal receipts but never consume a flow quota.
	needsQuota := selected.Rule != nil && catalog.Allows(*selected.Rule, set.Revision)
	if selected.Rule != nil {
		_, err = causal.Next(*h.Cause, selected.Rule.ID, h.TicketID, causal.Execution(catalog.Dataset, org, h.TicketID, h.Version, selected.Rule.ID), c.Depth, c.MaxCauseBytes)
		if err != nil {
			needsQuota = false
		}
	}
	if needsQuota {
		allowed, after, err := c.Quota.Allow(ctx, org, selected.Rule.Action.Weight)
		if errors.Is(err, flowlimit.ErrWeight) {
			selected.Rule = nil
			selected.Reason = "weight_exceeds_quota_burst"
		} else if err != nil {
			return &autoRetry{time.Second, linkerrors.Transient("quota_unavailable", err)}
		}
		if err == nil && !allowed {
			if after > 2*time.Second {
				after = 2 * time.Second
			}
			after += time.Duration(rand.Int64N(int64(after/10 + 1)))
			return &autoRetry{after, linkerrors.Transient("quota_denied", fmt.Errorf("shared quota unavailable"))}
		}
	}
	select {
	case c.slots <- struct{}{}:
		defer func() { <-c.slots }()
	default:
		return &autoRetry{50 * time.Millisecond, linkerrors.Transient("local_inflight", fmt.Errorf("Auto in-flight limit"))}
	}
	txCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	result, err := c.Store.ExecuteAutomation(txCtx, catalog.Dataset, org, h, set, selected, c.Depth, c.MaxCauseBytes, c.Hooks)
	if err != nil {
		return linkerrors.Transient("auto_transaction", err)
	}
	c.Log.InfoContext(ctx, "auto completed", "ticket_id", h.TicketID, "input_version", h.Version, "rule_id", result.RuleID, "state", result.State, "reason", result.Reason, "execution_id", result.ExecutionID)
	if c.Observe != nil {
		return c.Observe(e, result)
	}
	return nil
}
