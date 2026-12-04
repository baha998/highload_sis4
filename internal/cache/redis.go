package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"product-catalog/internal/catalog"
	"product-catalog/internal/observability"
	"product-catalog/internal/resilience"
)

type Redis struct {
	client    *redis.Client
	ttl       time.Duration
	namespace string
	metrics   *observability.Metrics
	breaker   *resilience.Breaker
}

var namespacePattern = regexp.MustCompile("^[a-zA-Z0-9_-]{1,64}$")
var errRedisCircuitOpen = errors.New("Redis circuit breaker open")

func Open(uri, namespace string, ttl time.Duration, m *observability.Metrics, breaker *resilience.Breaker) (*Redis, error) {
	if !namespacePattern.MatchString(namespace) {
		return nil, fmt.Errorf("invalid cache key namespace")
	}
	opt, err := redis.ParseURL(uri)
	if err != nil {
		return nil, err
	}
	opt.MaxRetries = -1
	opt.DialTimeout = 100 * time.Millisecond
	opt.ReadTimeout = 100 * time.Millisecond
	opt.WriteTimeout = 100 * time.Millisecond
	opt.PoolTimeout = 100 * time.Millisecond
	opt.ContextTimeoutEnabled = true
	opt.PoolSize = 32
	return &Redis{client: redis.NewClient(opt), ttl: ttl, namespace: namespace, metrics: m, breaker: breaker}, nil
}

func (r *Redis) Close() error { return r.client.Close() }

func (r *Redis) keys(id int64) []string {
	key := r.namespace + ":v1:{" + strconv.FormatInt(id, 10) + "}"
	return []string{key + ":card", key + ":fence"}
}

func (r *Redis) Get(ctx context.Context, id int64) (catalog.Product, bool) {
	var p catalog.Product
	var body []byte
	err := r.call(ctx, func(ctx context.Context) error {
		var err error
		body, err = r.client.HGet(ctx, r.keys(id)[0], "body").Bytes()
		return err
	})
	outcome := "error"
	switch {
	case errors.Is(err, errRedisCircuitOpen):
		outcome = "bypass"
	case err == redis.Nil:
		outcome = "miss"
	case err == nil && json.Unmarshal(body, &p) == nil && p.ID == id && p.Version > 0:
		outcome = "hit"
	}
	r.metrics.Cache.WithLabelValues(outcome).Inc()
	return p, outcome == "hit"
}

func (r *Redis) call(ctx context.Context, operation func(context.Context) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	complete, ok := r.breaker.Allow()
	if !ok {
		return errRedisCircuitOpen
	}
	deadline, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	err := operation(deadline)
	switch {
	case err == nil || errors.Is(err, redis.Nil):
		complete(resilience.Success)
	case ctx.Err() != nil:
		complete(resilience.Ignore)
	default:
		complete(resilience.Failure)
	}
	return err
}

const putScript = `
local fence = redis.call('GET', KEYS[2])
local old = redis.call('HGET', KEYS[1], 'version')
if (not fence or fence <= ARGV[1]) and (not old or old <= ARGV[1]) then
  redis.call('HSET', KEYS[1], 'version', ARGV[1], 'body', ARGV[2])
  redis.call('PEXPIRE', KEYS[1], ARGV[3])
end
return 1`

const invalidateScript = `
local fence = redis.call('GET', KEYS[2])
local old = redis.call('HGET', KEYS[1], 'version')
if not fence or fence <= ARGV[1] then
  redis.call('SET', KEYS[2], ARGV[1], 'PX', ARGV[2])
end
if old and old <= ARGV[1] then
  redis.call('DEL', KEYS[1])
end
return 1`

func (r *Redis) Put(ctx context.Context, p catalog.Product) {
	body, err := json.Marshal(p)
	if err != nil {
		return
	}
	// Keep integer versions exact inside Lua and spread expirations across products.
	ttl := r.ttl + r.ttl*time.Duration(p.ID%17)/100
	_ = r.call(ctx, func(ctx context.Context) error {
		return r.client.Eval(ctx, putScript, r.keys(p.ID), fmt.Sprintf("%019d", p.Version), body, max(1, ttl.Milliseconds())).Err()
	})
}

func (r *Redis) Invalidate(ctx context.Context, p catalog.Product) {
	_ = r.call(context.WithoutCancel(ctx), func(ctx context.Context) error {
		return r.client.Eval(ctx, invalidateScript, r.keys(p.ID), fmt.Sprintf("%019d", p.Version), (2*r.ttl + time.Minute).Milliseconds()).Err()
	})
}
