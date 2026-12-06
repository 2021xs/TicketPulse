package flowlimit

import (
	"context"
	_ "embed"
	"fmt"
	"github.com/redis/go-redis/v9"
	"sync/atomic"
	"time"
)

//go:embed token.lua
var tokenScript string

//go:embed gcra.lua
var gcraScript string

type Redis struct {
	Client *redis.Client
	config Config
	script *redis.Script
	Calls  atomic.Int64
	Nanos  atomic.Int64
}

func NewRedis(address, password string, c Config) (*Redis, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if c.Algorithm != "token" && c.Algorithm != "gcra" {
		return nil, fmt.Errorf("Redis algorithm required")
	}
	client := redis.NewClient(&redis.Options{Addr: address, Password: password, PoolSize: 4, MaxActiveConns: 4, PoolTimeout: 250 * time.Millisecond, MinIdleConns: 0, MaxRetries: -1, DialTimeout: 250 * time.Millisecond, ReadTimeout: 250 * time.Millisecond, WriteTimeout: 250 * time.Millisecond, ContextTimeoutEnabled: true})
	lua := tokenScript
	if c.Algorithm == "gcra" {
		lua = gcraScript
	}
	return &Redis{Client: client, config: c, script: redis.NewScript(lua)}, nil
}
func (r *Redis) Close() error { return r.Client.Close() }
func (r *Redis) Keys(org int64) []string {
	// Shared Hash Tag required for all-or-none Cluster Lua; global quota is a hotspot.
	tag := "{" + r.config.Prefix + "}"
	return []string{tag + ":" + r.config.Algorithm + ":global", fmt.Sprintf("%s:%s:org:%d", tag, r.config.Algorithm, org), tag + ":config"}
}
func (r *Redis) Allow(ctx context.Context, org, weight int64) (bool, time.Duration, error) {
	if org < 1 || weight < 1 || weight > r.config.Global.Burst || weight > r.config.Organization.Burst {
		return false, 0, ErrWeight
	}
	bounded, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	start := time.Now()
	defer func() { r.Calls.Add(1); r.Nanos.Add(time.Since(start).Nanoseconds()) }()
	signature := fmt.Sprintf("v1:%s:%g:%d:%g:%d", r.config.Algorithm, r.config.Global.Rate, r.config.Global.Burst, r.config.Organization.Rate, r.config.Organization.Burst)
	result, err := r.script.Run(bounded, r.Client, r.Keys(org), weight, r.config.Global.Rate, r.config.Global.Burst, r.config.Organization.Rate, r.config.Organization.Burst, signature).Int64Slice()
	if err != nil {
		return false, 0, err
	}
	if len(result) != 2 {
		return false, 0, fmt.Errorf("invalid quota response")
	}
	if result[0] == -2 {
		return false, 0, fmt.Errorf("QUOTA_CONFIG_MISMATCH")
	}
	if result[0] == -3 {
		return false, 0, fmt.Errorf("QUOTA_STATE_INVALID")
	}
	if result[0] < 0 {
		return false, 0, ErrWeight
	}
	return result[0] == 1, time.Duration(result[1]) * time.Microsecond, nil
}
