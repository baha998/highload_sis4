package cache

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/redis/go-redis/v9"

	"product-catalog/internal/catalog"
	"product-catalog/internal/observability"
)

type redisHook struct {
	process redis.ProcessHook
}

func (h redisHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h redisHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h redisHook) ProcessHook(redis.ProcessHook) redis.ProcessHook { return h.process }

type fallbackRepo struct{ catalog.Repository }

func (fallbackRepo) Get(_ context.Context, id int64, _ bool) (catalog.Product, error) {
	return catalog.Product{ID: id, Version: 1}, nil
}

func TestRedisCircuitBypassesAllOperationsAndRecovers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		metrics := observability.New()
		breaker := metrics.CircuitBreaker("redis", 2, time.Second)
		cache, err := Open("redis://localhost:6379", "test", time.Minute, metrics, breaker)
		if err != nil {
			t.Fatal(err)
		}
		defer cache.Close()
		fail, calls := true, 0
		cache.client.AddHook(redisHook{process: func(_ context.Context, cmd redis.Cmder) error {
			calls++
			if fail {
				return errors.New("Redis unavailable")
			}
			cmd.(*redis.StringCmd).SetVal(`{"id":1,"version":2}`)
			return nil
		}})
		for range 2 {
			if _, hit := cache.Get(t.Context(), 1); hit {
				t.Fatal("failed Redis call reported a hit")
			}
		}
		service := catalog.New(fallbackRepo{}, cache, nil, catalog.CacheLoad{Timeout: time.Second})
		product, err := service.Get(t.Context(), 1, false)
		cache.Invalidate(t.Context(), product)
		if err != nil || product.ID != 1 || product.Version != 1 || calls != 2 {
			t.Fatalf("open Redis fallback: product = %+v, err = %v, Redis calls = %d", product, err, calls)
		}
		fail = false
		time.Sleep(time.Second)
		for range 2 {
			if product, hit := cache.Get(t.Context(), 1); !hit || product.Version != 2 {
				t.Fatalf("recovered Redis: product = %+v, hit = %v", product, hit)
			}
		}
		if calls != 4 {
			t.Fatalf("Redis calls after recovery = %d, want 4", calls)
		}
	})
}
