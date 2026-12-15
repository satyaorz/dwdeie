package limiter

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// acquireScript uses a Redis sorted set where each in-flight slot is stored
// with its expiry timestamp (ms). Expired slots from crashed workers are pruned
// automatically before checking capacity.
var acquireScript = redis.NewScript(`
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local expires_ms = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local token = ARGV[4]
local ttl_ms = tonumber(ARGV[5])

redis.call("ZREMRANGEBYSCORE", key, "-inf", now_ms)
local active = redis.call("ZCARD", key)
if active < limit then
    redis.call("ZADD", key, expires_ms, token)
    redis.call("PEXPIRE", key, ttl_ms)
    return 1
end
return 0
`)

// failureScript increments consecutive failures and opens the circuit breaker
// once threshold is reached.
var failureScript = redis.NewScript(`
local fails_key = KEYS[1]
local open_key = KEYS[2]
local threshold = tonumber(ARGV[1])
local cooldown_ms = tonumber(ARGV[2])

local fails = redis.call("INCR", fails_key)
redis.call("PEXPIRE", fails_key, cooldown_ms * 2)
if fails >= threshold then
    redis.call("SET", open_key, "1", "PX", cooldown_ms)
    redis.call("DEL", fails_key)
    return 1
end
return 0
`)

type Limiter struct {
	client          *redis.Client
	cbThreshold     int
	cbCooldown      time.Duration
	defaultSlotTTL  time.Duration
}

func New(addr string, cbThreshold int, cbCooldown time.Duration) *Limiter {
	if cbThreshold <= 0 {
		cbThreshold = 10
	}
	if cbCooldown <= 0 {
		cbCooldown = 60 * time.Second
	}
	rdb := redis.NewClient(&redis.Options{
		Addr:         addr,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
	})
	return &Limiter{
		client:         rdb,
		cbThreshold:    cbThreshold,
		cbCooldown:     cbCooldown,
		defaultSlotTTL: 30 * time.Second,
	}
}

func (l *Limiter) Ping(ctx context.Context) error {
	return l.client.Ping(ctx).Err()
}

func (l *Limiter) Close() error {
	return l.client.Close()
}

// Acquire tries to reserve one in-flight slot for endpointID.
// Returns (token, true, nil) when granted, or ("", false, nil) when capped.
func (l *Limiter) Acquire(ctx context.Context, endpointID string, limit int, lease time.Duration) (string, bool, error) {
	if limit <= 0 {
		limit = 5
	}
	if lease <= 0 {
		lease = l.defaultSlotTTL
	}
	token, err := randomToken()
	if err != nil {
		return "", false, err
	}
	nowMS := time.Now().UnixMilli()
	expiresMS := nowMS + lease.Milliseconds()
	ttlMS := lease.Milliseconds() * 2

	key := fmt.Sprintf("webhook:inflight:%s", endpointID)
	res, err := acquireScript.Run(ctx, l.client, []string{key}, nowMS, expiresMS, limit, token, ttlMS).Int64()
	if err != nil {
		return "", false, err
	}
	return token, res == 1, nil
}

func (l *Limiter) Release(ctx context.Context, endpointID, token string) error {
	if token == "" {
		return nil
	}
	key := fmt.Sprintf("webhook:inflight:%s", endpointID)
	return l.client.ZRem(ctx, key, token).Err()
}

// IsCircuitOpen returns whether the endpoint circuit breaker is currently open
// and its remaining cooldown duration.
func (l *Limiter) IsCircuitOpen(ctx context.Context, endpointID string) (bool, time.Duration, error) {
	openKey := fmt.Sprintf("webhook:cb:open:%s", endpointID)
	ttl, err := l.client.PTTL(ctx, openKey).Result()
	if err != nil {
		return false, 0, err
	}
	if ttl > 0 {
		return true, ttl, nil
	}
	return false, 0, nil
}

func (l *Limiter) RecordSuccess(ctx context.Context, endpointID string) error {
	pipe := l.client.Pipeline()
	pipe.Del(ctx, fmt.Sprintf("webhook:cb:fails:%s", endpointID))
	pipe.Del(ctx, fmt.Sprintf("webhook:cb:open:%s", endpointID))
	_, err := pipe.Exec(ctx)
	return err
}

// RecordFailure records a delivery failure and returns true if it tripped the breaker.
func (l *Limiter) RecordFailure(ctx context.Context, endpointID string) (bool, error) {
	failsKey := fmt.Sprintf("webhook:cb:fails:%s", endpointID)
	openKey := fmt.Sprintf("webhook:cb:open:%s", endpointID)
	res, err := failureScript.Run(
		ctx,
		l.client,
		[]string{failsKey, openKey},
		l.cbThreshold,
		l.cbCooldown.Milliseconds(),
	).Int64()
	if err != nil {
		return false, err
	}
	return res == 1, nil
}

func randomToken() (string, error) {
	b := make([]byte, 12)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
