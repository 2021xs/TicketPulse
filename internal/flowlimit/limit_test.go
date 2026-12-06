package flowlimit

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestLocalWeightedAtomicQuotaAndRefill(t *testing.T) {
	c := Config{Global: Limit{Rate: 10, Burst: 4}, Organization: Limit{Rate: 2, Burst: 2}, Prefix: "unit", Algorithm: "local"}
	l, _ := NewLocal(c)
	now := time.Unix(100, 0)
	l.clock = func() time.Time { return now }
	if ok, _, err := l.Allow(context.Background(), 1, 2); !ok || err != nil {
		t.Fatal(ok, err)
	}
	before := l.global
	if ok, after, err := l.Allow(context.Background(), 1, 1); ok || after != 500*time.Millisecond || err != nil {
		t.Fatal(ok, after, err)
	}
	if l.global != before {
		t.Fatal("partial global deduction")
	}
	if ok, _, err := l.Allow(context.Background(), 2, 2); !ok || err != nil {
		t.Fatal(ok, err)
	}
	now = now.Add(time.Second)
	if ok, _, err := l.Allow(context.Background(), 1, 2); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if _, _, err := l.Allow(context.Background(), 1, 3); !errors.Is(err, ErrWeight) {
		t.Fatal(err)
	}
}
func TestWaitCancellationAndBudget(t *testing.T) {
	c := Config{Global: Limit{Rate: 1, Burst: 1}, Organization: Limit{Rate: 1, Burst: 1}, Prefix: "wait", Algorithm: "local"}
	l, _ := NewLocal(c)
	l.Allow(context.Background(), 1, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := Wait(ctx, l, 1, 1, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := Wait(context.Background(), l, 1, 1, 10*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}
