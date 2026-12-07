// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package store // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/store"

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// RedisOptions configures a Redis-backed DecisionStore.
type RedisOptions struct {
	// KeyPrefix is prepended to every key.
	KeyPrefix string
	// KeepTTL is the lifetime of keep keys.
	KeepTTL time.Duration
	// FirstSeenTTL is the lifetime of first_seen keys.
	FirstSeenTTL time.Duration
	// ReadBatchSize is the maximum number of keys in one MGET.
	ReadBatchSize int
	// RateLimit is the maximum number of kept traces per window, across all collectors.
	// 0 disables rate limiting.
	RateLimit int64
	// RateWindow is the length of a rate-limit window.
	RateWindow time.Duration
	// CallTimeout bounds every call to Redis, including all commands of a pipeline.
	CallTimeout time.Duration
}

// RedisStore is a DecisionStore backed by a single Redis endpoint.
type RedisStore struct {
	client redis.UniversalClient
	opts   RedisOptions
	keys   keyspace
}

var _ DecisionStore = (*RedisStore)(nil)

// NewRedisStore returns a store that uses client. The store owns the client and
// closes it on Close.
func NewRedisStore(client redis.UniversalClient, opts RedisOptions) (*RedisStore, error) {
	switch {
	case opts.KeyPrefix == "":
		return nil, errors.New("key prefix must not be empty")
	case opts.KeepTTL <= 0, opts.FirstSeenTTL <= 0:
		return nil, errors.New("key TTLs must be greater than 0")
	case opts.ReadBatchSize <= 0:
		return nil, errors.New("read batch size must be greater than 0")
	case opts.CallTimeout <= 0:
		return nil, errors.New("call timeout must be greater than 0")
	case opts.RateLimit > 0 && opts.RateWindow <= 0:
		return nil, errors.New("rate window must be greater than 0 when a rate limit is set")
	}
	return &RedisStore{client: client, opts: opts, keys: keyspace{prefix: opts.KeyPrefix}}, nil
}

func (s *RedisStore) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, s.opts.CallTimeout)
}

// FirstSeen implements DecisionStore. For each trace it pipelines SET NX (with
// the first_seen TTL) followed by GET, so one round trip both claims the anchor
// and returns whichever collector's anchor won.
func (s *RedisStore) FirstSeen(ctx context.Context, ids []pcommon.TraceID, now time.Time) []FirstSeenResult {
	results := make([]FirstSeenResult, len(ids))
	if len(ids) == 0 {
		return results
	}
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()

	nowMs := now.UnixMilli()
	gets := make([]*redis.StringCmd, len(ids))
	pipe := s.client.Pipeline()
	for i, id := range ids {
		key := s.keys.firstSeenKey(id)
		pipe.SetNX(ctx, key, nowMs, s.opts.FirstSeenTTL)
		gets[i] = pipe.Get(ctx, key)
	}
	_, _ = pipe.Exec(ctx) // errors are reported per command below

	for i, get := range gets {
		ms, err := get.Int64()
		if err != nil {
			results[i].Err = fmt.Errorf("read first_seen: %w", err)
			continue
		}
		results[i].Time = time.UnixMilli(ms)
	}
	return results
}

// MarkKeep implements DecisionStore. The value of a keep key is the name of the
// policy that kept the trace. SET NX keeps the first writer's policy name.
func (s *RedisStore) MarkKeep(ctx context.Context, reqs []KeepRequest) []error {
	errs := make([]error, len(reqs))
	if len(reqs) == 0 {
		return errs
	}
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()

	cmds := make([]*redis.BoolCmd, len(reqs))
	pipe := s.client.Pipeline()
	for i, r := range reqs {
		cmds[i] = pipe.SetNX(ctx, s.keys.keepKey(r.TraceID), r.Policy, s.opts.KeepTTL)
	}
	_, _ = pipe.Exec(ctx)

	for i, cmd := range cmds {
		if err := cmd.Err(); err != nil {
			errs[i] = fmt.Errorf("write keep: %w", err)
		}
	}
	return errs
}

// GetDecisions implements DecisionStore. Keys are read with MGET in chunks of
// ReadBatchSize; all chunks are sent in one pipeline.
func (s *RedisStore) GetDecisions(ctx context.Context, ids []pcommon.TraceID) []Decision {
	decisions := make([]Decision, len(ids))
	if len(ids) == 0 {
		return decisions
	}
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()

	type chunk struct {
		start int
		cmd   *redis.SliceCmd
	}
	chunks := make([]chunk, 0, (len(ids)+s.opts.ReadBatchSize-1)/s.opts.ReadBatchSize)
	pipe := s.client.Pipeline()
	for start := 0; start < len(ids); start += s.opts.ReadBatchSize {
		end := min(start+s.opts.ReadBatchSize, len(ids))
		names := make([]string, end-start)
		for i := range names {
			names[i] = s.keys.keepKey(ids[start+i])
		}
		chunks = append(chunks, chunk{start: start, cmd: pipe.MGet(ctx, names...)})
	}
	_, _ = pipe.Exec(ctx)

	for _, c := range chunks {
		vals, err := c.cmd.Result()
		for i := range c.cmd.Args()[1:] {
			d := &decisions[c.start+i]
			if err != nil {
				d.Err = fmt.Errorf("read keep: %w", err)
				continue
			}
			if policy, ok := vals[i].(string); ok {
				d.Keep = true
				d.Policy = policy
			}
		}
	}
	return decisions
}

// AllowRate implements DecisionStore with a fixed window shared by all
// collectors: INCR on a key named after the window, with a TTL of two windows
// so old keys expire.
func (s *RedisStore) AllowRate(ctx context.Context, now time.Time) (bool, error) {
	if s.opts.RateLimit <= 0 {
		return true, nil
	}
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()

	key := s.keys.rateKey(now.UnixNano() / int64(s.opts.RateWindow))
	pipe := s.client.Pipeline()
	incr := pipe.Incr(ctx, key)
	pipe.PExpire(ctx, key, 2*s.opts.RateWindow)
	if _, err := pipe.Exec(ctx); err != nil {
		return false, fmt.Errorf("rate limit: %w", err)
	}
	return incr.Val() <= s.opts.RateLimit, nil
}

// Ping checks that Redis is reachable.
func (s *RedisStore) Ping(ctx context.Context) error {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	return s.client.Ping(ctx).Err()
}

// Close implements DecisionStore.
func (s *RedisStore) Close() error {
	return s.client.Close()
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }
