//go:build integration && m6

package flowlimit

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// Test-only SDK/network observations, distinct from Lua's internal Redis commands.
type wireCounter struct{ commands, sent, received atomic.Int64 }
type countedConn struct {
	net.Conn
	counter *wireCounter
}

func (c *countedConn) Write(p []byte) (int, error) {
	n, e := c.Conn.Write(p)
	c.counter.sent.Add(int64(n))
	return n, e
}
func (c *countedConn) Read(p []byte) (int, error) {
	n, e := c.Conn.Read(p)
	c.counter.received.Add(int64(n))
	return n, e
}
func (c *wireCounter) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, e := next(ctx, network, address)
		if e != nil {
			return nil, e
		}
		return &countedConn{conn, c}, nil
	}
}
func (c *wireCounter) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error { c.commands.Add(1); return next(ctx, cmd) }
}
func (c *wireCounter) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		c.commands.Add(int64(len(cmds)))
		return next(ctx, cmds)
	}
}

func redisFor(t *testing.T, algorithm, tag string, g, o Limit) *Redis {
	t.Helper()
	address := os.Getenv("TICKETPULSE_REDIS_ADDR")
	if address != "127.0.0.1:16381" {
		t.Fatal("M6 Redis integration only permits its owned isolated endpoint")
	}
	r, err := NewRedis(address, "", Config{Global: g, Organization: o, Prefix: tag, Algorithm: algorithm})
	if err != nil {
		t.Fatal(err)
	}
	if err = r.Client.Ping(context.Background()).Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}
func TestM603SharedAtomicWeightedQuota(t *testing.T) {
	for _, algorithm := range []string{"token", "gcra"} {
		t.Run(algorithm, func(t *testing.T) {
			tag := fmt.Sprintf("atomic_%d", time.Now().UnixNano())
			g, o := Limit{Rate: 1, Burst: 4}, Limit{Rate: .1, Burst: 2}
			a, b := redisFor(t, algorithm, tag, g, o), redisFor(t, algorithm, tag, g, o)
			if ok, _, e := a.Allow(context.Background(), 1, 2); !ok || e != nil {
				t.Fatal(ok, e)
			}
			var before string
			if algorithm == "token" {
				before = a.Client.Get(context.Background(), a.Keys(1)[0]).Val()
			} else {
				before = a.Client.Get(context.Background(), a.Keys(1)[0]).Val()
			}
			if ok, after, e := b.Allow(context.Background(), 1, 1); ok || e != nil || after < 8*time.Second {
				t.Fatal(ok, after, e)
			}
			var after string
			if algorithm == "token" {
				after = a.Client.Get(context.Background(), a.Keys(1)[0]).Val()
			} else {
				after = a.Client.Get(context.Background(), a.Keys(1)[0]).Val()
			}
			if before != after {
				t.Fatal("partial global deduction on org refusal", before, after)
			}
			if ok, _, e := b.Allow(context.Background(), 2, 2); !ok || e != nil {
				t.Fatal("normal organization blocked by org1 failure", ok, e)
			}
			if ok, _, e := a.Allow(context.Background(), 3, 1); ok || e != nil {
				t.Fatal("global quota not shared", ok, e)
			}
			ttl := a.Client.PTTL(context.Background(), a.Keys(1)[0]).Val()
			if ttl <= 0 || ttl > 6*time.Second {
				t.Fatal("global TTL", ttl)
			}
		})
	}
}
func TestM603TwoClientsRateBurstAndLocalBaseline(t *testing.T) {
	type result struct {
		Mode              string
		Allowed           int64
		Rejected          int64
		ElapsedSeconds    float64
		Calls             int64
		MeanCallMicros    float64
		InputRate         float64
		Rate              float64
		Burst             int64
		WireCommands      int64
		WireSentBytes     int64
		WireReceivedBytes int64
	}
	var results []result
	for _, mode := range []string{"local", "token", "gcra"} {
		tag := fmt.Sprintf("rate_%d", time.Now().UnixNano())
		config := Config{Global: Limit{Rate: 10, Burst: 4}, Organization: Limit{Rate: 10, Burst: 4}, Prefix: tag, Algorithm: mode}
		var clients [2]Limiter
		var redisClients []*Redis
		var counters []*wireCounter
		if mode == "local" {
			for i := range clients {
				clients[i], _ = NewLocal(config)
			}
		} else {
			for i := range clients {
				if os.Getenv("TICKETPULSE_REDIS_ADDR") != "127.0.0.1:16381" {
					t.Fatal("owned Redis required")
				}
				r, err := NewRedis(os.Getenv("TICKETPULSE_REDIS_ADDR"), "", config)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { r.Close() })
				wire := &wireCounter{}
				r.Client.AddHook(wire)
				if err = r.Client.Ping(context.Background()).Err(); err != nil {
					t.Fatal(err)
				}
				counters = append(counters, wire)
				clients[i] = r
				redisClients = append(redisClients, r)
			}
		}
		var mu sync.Mutex
		allowed, rejected := int64(0), int64(0)
		start := time.Now()
		var wg sync.WaitGroup
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(index int) {
				defer wg.Done()
				for n := 0; n < 240; n++ {
					at := start.Add(time.Duration(n) * 25 * time.Millisecond)
					if d := time.Until(at); d > 0 {
						time.Sleep(d)
					}
					ok, _, err := clients[index].Allow(context.Background(), 1, 1)
					if err != nil {
						t.Errorf("quota call: %v", err)
						return
					}
					mu.Lock()
					if ok {
						allowed++
					} else {
						rejected++
					}
					mu.Unlock()
				}
			}(i)
		}
		wg.Wait()
		elapsed := time.Since(start).Seconds()
		upper := float64(config.Global.Burst) + elapsed*config.Global.Rate
		if mode != "local" && float64(allowed) > upper+1 {
			t.Fatal("shared quota overshoot", allowed, upper)
		}
		if mode == "local" && float64(allowed) <= upper+2 {
			t.Fatal("baseline failed to show independent quota", allowed, upper)
		}
		if mode != "local" && allowed < 57 {
			t.Fatal("shared quota underutilized", allowed)
		}
		r := result{Mode: mode, Allowed: allowed, Rejected: rejected, ElapsedSeconds: elapsed, InputRate: 80, Rate: 10, Burst: 4}
		for _, c := range redisClients {
			r.Calls += c.Calls.Load()
			r.MeanCallMicros += float64(c.Nanos.Load()) / 1000
		}
		for _, c := range counters {
			r.WireCommands += c.commands.Load()
			r.WireSentBytes += c.sent.Load()
			r.WireReceivedBytes += c.received.Load()
		}
		if r.Calls > 0 {
			r.MeanCallMicros /= float64(r.Calls)
		}
		results = append(results, r)
	}
	b, _ := json.MarshalIndent(results, "", "  ")
	t.Log(string(b))
	dir := os.Getenv("TICKETPULSE_M6_EVIDENCE_DIR")
	if dir == "" {
		t.Fatal("evidence path required")
	}
	os.MkdirAll(dir, 0755)
	os.WriteFile(filepath.Join(dir, "distributed-rate.json"), b, 0600)
}
func TestM603WaitCancelAndRedisUnavailable(t *testing.T) {
	r := redisFor(t, "token", fmt.Sprintf("wait_%d", time.Now().UnixNano()), Limit{Rate: 1, Burst: 1}, Limit{Rate: 1, Burst: 1})
	r.Allow(context.Background(), 1, 1)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)
	start := time.Now()
	if err := Wait(ctx, r, 1, 1, 2*time.Second); err != context.Canceled {
		t.Fatal(err)
	}
	if time.Since(start) > 300*time.Millisecond {
		t.Fatal("cancellation not bounded")
	}
	bad, err := NewRedis("127.0.0.1:16382", "", r.config)
	if err != nil {
		t.Fatal(err)
	}
	defer bad.Close()
	start = time.Now()
	ok, _, err := bad.Allow(context.Background(), 1, 1)
	if ok || err == nil || time.Since(start) > 600*time.Millisecond {
		t.Fatal("Redis fail-open or unbounded wait", ok, err, time.Since(start))
	}
}

func TestM603ConfigMismatchAndCorruptedDimensionHaveNoPartialDebit(t *testing.T) {
	for _, algorithm := range []string{"token", "gcra"} {
		tag := fmt.Sprintf("bad_%d", time.Now().UnixNano())
		a := redisFor(t, algorithm, tag, Limit{Rate: 2, Burst: 4}, Limit{Rate: 2, Burst: 4})
		a.Allow(context.Background(), 1, 1)
		before := a.Client.Get(context.Background(), a.Keys(1)[0]).Val()
		different := redisFor(t, algorithm, tag, Limit{Rate: 3, Burst: 4}, Limit{Rate: 2, Burst: 4})
		if ok, _, err := different.Allow(context.Background(), 1, 1); ok || err == nil {
			t.Fatal("mismatched config admitted")
		}
		other := "gcra"
		if algorithm == "gcra" {
			other = "token"
		}
		mixed := redisFor(t, other, tag, Limit{Rate: 2, Burst: 4}, Limit{Rate: 2, Burst: 4})
		if ok, _, err := mixed.Allow(context.Background(), 1, 1); ok || err == nil {
			t.Fatal("mixed algorithms doubled shared quota")
		}
		a.Client.Set(context.Background(), a.Keys(1)[1], "corrupted", time.Minute)
		if ok, _, err := a.Allow(context.Background(), 1, 1); ok || err == nil {
			t.Fatal("corrupt quota accepted")
		}
		if a.Client.Get(context.Background(), a.Keys(1)[0]).Val() != before {
			t.Fatal("global partially consumed on failed dimension")
		}
	}
}
