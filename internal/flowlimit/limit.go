// Package flowlimit governs resource attempts, never business idempotency.
package flowlimit

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"regexp"
	"sync"
	"time"
)

type Limit struct {
	Rate  float64
	Burst int64
}
type Config struct {
	Global       Limit
	Organization Limit
	Prefix       string
	Algorithm    string
}

func (c Config) Validate() error {
	for _, l := range []Limit{c.Global, c.Organization} {
		if math.IsNaN(l.Rate) || math.IsInf(l.Rate, 0) || l.Rate < 0.1 || l.Rate > 100000 || l.Burst < 1 || l.Burst > 10000 {
			return fmt.Errorf("invalid flow quota bounds")
		}
	}
	if !regexp.MustCompile("^[a-zA-Z0-9_-]{1,64}$").MatchString(c.Prefix) {
		return fmt.Errorf("invalid quota namespace")
	}
	if c.Algorithm != "token" && c.Algorithm != "gcra" && c.Algorithm != "local" {
		return fmt.Errorf("invalid quota algorithm")
	}
	return nil
}

type Limiter interface {
	Allow(context.Context, int64, int64) (bool, time.Duration, error)
}

var ErrWeight = errors.New("weight_exceeds_quota_burst")

type bucket struct {
	Tokens float64
	At     time.Time
}
type Local struct {
	mu     sync.Mutex
	config Config
	global bucket
	org    map[int64]bucket
	clock  func() time.Time
}

func NewLocal(c Config) (*Local, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return &Local{config: c, org: map[int64]bucket{}, clock: time.Now}, nil
}
func refill(b bucket, l Limit, now time.Time) bucket {
	if b.At.IsZero() {
		return bucket{float64(l.Burst), now}
	}
	elapsed := now.Sub(b.At).Seconds()
	if elapsed < 0 {
		elapsed = 0
	}
	return bucket{math.Min(float64(l.Burst), b.Tokens+elapsed*l.Rate), now}
}
func (l *Local) Allow(ctx context.Context, org, weight int64) (bool, time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return false, 0, err
	}
	if org < 1 || weight < 1 || weight > l.config.Global.Burst || weight > l.config.Organization.Burst {
		return false, 0, ErrWeight
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.clock()
	if _, ok := l.org[org]; !ok && len(l.org) >= 4096 {
		for id, b := range l.org {
			if now.Sub(b.At) > time.Duration(math.Ceil(float64(l.config.Organization.Burst)/l.config.Organization.Rate))*time.Second {
				delete(l.org, id)
			}
		}
		if len(l.org) >= 4096 {
			return false, 0, fmt.Errorf("local quota organization budget exceeded")
		}
	}
	g, o := refill(l.global, l.config.Global, now), refill(l.org[org], l.config.Organization, now)
	after := math.Max((float64(weight)-g.Tokens)/l.config.Global.Rate, (float64(weight)-o.Tokens)/l.config.Organization.Rate)
	if after > 0 {
		return false, time.Duration(math.Ceil(after * float64(time.Second))), nil
	}
	g.Tokens -= float64(weight)
	o.Tokens -= float64(weight)
	l.global = g
	l.org[org] = o
	return true, 0, nil
}

// Wait bounds one call by a cumulative budget. Auto immediately pauses its partition instead.
func Wait(ctx context.Context, l Limiter, org, weight int64, budget time.Duration) error {
	if budget <= 0 || budget > 10*time.Second {
		return fmt.Errorf("invalid quota wait budget")
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	deadline := time.Now().Add(budget)
	attempts := 0
	for {
		attempts++
		ok, after, err := l.Allow(ctx, org, weight)
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		if after < time.Millisecond {
			after = time.Millisecond
		}
		after += time.Duration(rand.Int64N(int64(after/10 + 1)))
		if after > time.Second {
			after = time.Second
		}
		if time.Now().Add(after).After(deadline) || attempts >= 64 {
			return context.DeadlineExceeded
		}
		timer := time.NewTimer(after)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
