package ratelimit

import (
	"context"
	_ "embed"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed token_bucket.lua
var tokenBucketLua string

const (
	ReasonRPM          = "rpm"
	ReasonTPM          = "tpm"
	ReasonRequestLarge = "request_too_large"
)

type Config struct {
	RPM int
	TPM int
}

type Decision struct {
	Allowed    bool
	Reason     string
	RetryAfter time.Duration
}

type Limiter struct {
	client redis.Scripter
	script *redis.Script
	cfg    Config

	rpmRate string
	tpmRate string
	rpmCap  string
	tpmCap  string
}

func New(client redis.Scripter, cfg Config) *Limiter {
	perMs := func(perMinute int) string {
		return strconv.FormatFloat(float64(perMinute)/60000.0, 'f', -1, 64)
	}
	return &Limiter{
		client:  client,
		script:  redis.NewScript(tokenBucketLua),
		cfg:     cfg,
		rpmRate: perMs(cfg.RPM),
		tpmRate: perMs(cfg.TPM),
		rpmCap:  strconv.Itoa(cfg.RPM),
		tpmCap:  strconv.Itoa(cfg.TPM),
	}
}

// Allow debits one request and `tokens` estimated LLM tokens from the tenant's
// buckets, atomically. The hash tag keeps both keys in one cluster slot.
func (l *Limiter) Allow(ctx context.Context, tenantID string, tokens int) (Decision, error) {
	if tokens < 1 {
		tokens = 1
	}
	if tokens > l.cfg.TPM {
		return Decision{Reason: ReasonRequestLarge}, nil
	}

	keys := []string{
		fmt.Sprintf("aegis:rl:{%s}:rpm", tenantID),
		fmt.Sprintf("aegis:rl:{%s}:tpm", tenantID),
	}
	res, err := l.script.Run(ctx, l.client, keys, l.rpmCap, l.rpmRate, l.tpmCap, l.tpmRate, tokens).Int64Slice()
	if err != nil {
		return Decision{}, fmt.Errorf("rate limiter script: %w", err)
	}
	if len(res) != 3 {
		return Decision{}, fmt.Errorf("rate limiter script: unexpected reply length %d", len(res))
	}

	if res[0] == 1 {
		return Decision{Allowed: true}, nil
	}
	d := Decision{RetryAfter: time.Duration(res[2]) * time.Millisecond}
	switch res[1] {
	case 1:
		d.Reason = ReasonRPM
	default:
		d.Reason = ReasonTPM
	}
	return d, nil
}
