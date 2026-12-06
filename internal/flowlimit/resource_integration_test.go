//go:build integration && m6

package flowlimit

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestM603NoEvictionOOMRefusesQuotaAndRestores(t *testing.T) {
	r := redisFor(t, "token", fmt.Sprintf("oom_%d", time.Now().UnixNano()), Limit{Rate: .1, Burst: 4}, Limit{Rate: .1, Burst: 4})
	ctx := context.Background()
	if ok, _, err := r.Allow(ctx, 1, 1); err != nil || !ok {
		t.Fatal(ok, err)
	}
	original, err := r.Client.ConfigGet(ctx, "maxmemory").Result()
	if err != nil {
		t.Fatal(err)
	}
	policy, err := r.Client.ConfigGet(ctx, "maxmemory-policy").Result()
	if err != nil || policy["maxmemory-policy"] != "noeviction" {
		t.Fatal(policy, err)
	}
	before := r.Client.Get(ctx, r.Keys(1)[0]).Val()
	orgBefore := r.Client.Get(ctx, r.Keys(1)[1]).Val()
	infoBefore, err := r.Client.Info(ctx, "memory").Result()
	if err != nil {
		t.Fatal(err)
	}
	// The endpoint is ownership-restricted; no other environment is reconfigured.
	// 1 byte forces Redis OOM without unbounded allocations or pressure on the host.
	if err = r.Client.ConfigSet(ctx, "maxmemory", "1").Err(); err != nil {
		t.Fatal(err)
	}
	defer r.Client.ConfigSet(ctx, "maxmemory", original["maxmemory"])
	start := time.Now()
	ok, _, problem := r.Allow(ctx, 1, 1)
	if ok || problem == nil {
		t.Fatal("OOM failed open", ok, problem)
	}
	if r.Client.Get(ctx, r.Keys(1)[0]).Val() != before || r.Client.Get(ctx, r.Keys(1)[1]).Val() != orgBefore {
		t.Fatal("OOM partially consumed quota")
	}
	if err = r.Client.ConfigSet(ctx, "maxmemory", original["maxmemory"]).Err(); err != nil {
		t.Fatal(err)
	}
	if ok, _, err = r.Allow(ctx, 1, 1); err != nil || !ok {
		t.Fatal("restore failed", ok, err)
	}
	result := map[string]any{"at": time.Now().UTC(), "injection": "maxmemory=1 byte under noeviction", "original": original, "policy": policy, "memory_before": infoBefore, "elapsed_ms": time.Since(start).Seconds() * 1000, "error": problem.Error(), "no_partial_debit": true, "recovered": true, "host_memory_load_added_bytes": 0}
	b, _ := json.MarshalIndent(result, "", "  ")
	dir := os.Getenv("TICKETPULSE_M6_EVIDENCE_DIR")
	if dir == "" {
		t.Fatal("evidence required")
	}
	os.MkdirAll(dir, 0700)
	if err = os.WriteFile(filepath.Join(dir, "redis-oom.json"), b, 0600); err != nil {
		t.Fatal(err)
	}
}
