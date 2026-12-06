//go:build integration && m6

package flowlimit

import (
	"context"
	redis "github.com/redis/go-redis/v9"

	"fmt"
	"net"
	"os"

	"sync/atomic"
	"testing"
	"time"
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
	r, err := NewRedis(address, "", Config{Global: g, Organization: o, Prefix: tag})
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
	for _, algorithm := range []string{"token"} {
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

func TestM603ConfigMismatchAndCorruptedDimensionHaveNoPartialDebit(t *testing.T) {
	for _, algorithm := range []string{"token"} {
		tag := fmt.Sprintf("bad_%d", time.Now().UnixNano())
		a := redisFor(t, algorithm, tag, Limit{Rate: 2, Burst: 4}, Limit{Rate: 2, Burst: 4})
		a.Allow(context.Background(), 1, 1)
		before := a.Client.Get(context.Background(), a.Keys(1)[0]).Val()
		different := redisFor(t, algorithm, tag, Limit{Rate: 3, Burst: 4}, Limit{Rate: 2, Burst: 4})
		if ok, _, err := different.Allow(context.Background(), 1, 1); ok || err == nil {
			t.Fatal("mismatched config admitted")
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

func TestRedisTwoClientsShareWeightedBurstAndRefill(t *testing.T) {
	tag := fmt.Sprintf("shared_%d", time.Now().UnixNano())
	a := redisFor(t, "token", tag, Limit{Rate: 20, Burst: 4}, Limit{Rate: 20, Burst: 4})
	b := redisFor(t, "token", tag, Limit{Rate: 20, Burst: 4}, Limit{Rate: 20, Burst: 4})
	ctx := context.Background()
	if ok, _, err := a.Allow(ctx, 1, 3); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if ok, after, err := b.Allow(ctx, 1, 2); ok || after <= 0 || err != nil {
		t.Fatal("clients did not share remaining burst", ok, after, err)
	}
	time.Sleep(120 * time.Millisecond)
	if ok, _, err := b.Allow(ctx, 1, 2); !ok || err != nil {
		t.Fatal("token refill unavailable", ok, err)
	}
}
func TestRedisCanceledAndUnavailableFailClosed(t *testing.T) {
	r := redisFor(t, "token", fmt.Sprintf("cancel_%d", time.Now().UnixNano()), Limit{Rate: 1, Burst: 1}, Limit{Rate: 1, Burst: 1})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if ok, _, err := r.Allow(ctx, 1, 1); ok || err != context.Canceled {
		t.Fatal("canceled quota request admitted", ok, err)
	}
	bad, err := NewRedis("127.0.0.1:16382", "", r.config)
	if err != nil {
		t.Fatal(err)
	}
	defer bad.Close()
	start := time.Now()
	ok, _, err := bad.Allow(context.Background(), 1, 1)
	if ok || err == nil || time.Since(start) > 600*time.Millisecond {
		t.Fatal("quota fail-open or unbounded attempt", ok, err)
	}
}
