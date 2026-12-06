//go:build integration && m2 && m6

package mysqlstore_test

import (
	"context"
	"time"
)

// Explicit test double: not a formal algorithm or deployment option.
type allowTestQuota struct{}

func (allowTestQuota) Allow(ctx context.Context, org, weight int64) (bool, time.Duration, error) {
	return true, 0, ctx.Err()
}
