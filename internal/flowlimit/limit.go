// Package flowlimit governs weighted attempts, never business idempotency.
package flowlimit

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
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
}

func (c Config) Validate() error {
	for _, l := range []Limit{c.Global, c.Organization} {
		if math.IsNaN(l.Rate) || math.IsInf(l.Rate, 0) || l.Rate < .1 || l.Rate > 100000 || l.Burst < 1 || l.Burst > 10000 {
			return fmt.Errorf("invalid flow quota bounds")
		}
	}
	if !regexp.MustCompile("^[a-zA-Z0-9_-]{1,64}$").MatchString(c.Prefix) {
		return fmt.Errorf("invalid quota namespace")
	}
	return nil
}

type Limiter interface {
	Allow(context.Context, int64, int64) (bool, time.Duration, error)
}

var ErrWeight = errors.New("weight_exceeds_quota_burst")
