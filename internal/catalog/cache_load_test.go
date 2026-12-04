package catalog

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type blockedCardRepo struct {
	Repository
	release <-chan struct{}
	calls   atomic.Int32
}

func (r *blockedCardRepo) Get(ctx context.Context, id int64, _ bool) (Product, error) {
	r.calls.Add(1)
	select {
	case <-ctx.Done():
		return Product{}, ctx.Err()
	case <-r.release:
		return Product{ID: id, Version: 1}, nil
	}
}

type emptyCardCache struct{ Cache }

func (emptyCardCache) Get(context.Context, int64) (Product, bool) { return Product{}, false }
func (emptyCardCache) Put(context.Context, Product)               {}

func TestCacheMissCoalescing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const followers = 8
		release := make(chan struct{})
		repo := &blockedCardRepo{release: release}
		var coalesced atomic.Int32
		service := New(repo, emptyCardCache{}, nil, CacheLoad{
			Timeout:     time.Second,
			OnCoalesced: func() { coalesced.Add(1) },
		})
		leaderCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		leader := make(chan error, 1)
		go func() {
			_, err := service.Get(leaderCtx, 42, false)
			leader <- err
		}()
		synctest.Wait()

		results := make(chan error, followers)
		for range followers {
			go func() {
				product, err := service.Get(t.Context(), 42, false)
				if err == nil && (product.ID != 42 || product.Version != 1) {
					err = errors.New("unexpected product from shared load")
				}
				results <- err
			}()
		}
		synctest.Wait()
		cancel()
		if err := <-leader; !errors.Is(err, context.Canceled) {
			t.Errorf("leader cancellation: %v", err)
		}
		close(release)
		for range followers {
			if err := <-results; err != nil {
				t.Error(err)
			}
		}
		if calls, shared := repo.calls.Load(), coalesced.Load(); calls != 1 || shared != followers {
			t.Fatalf("DB calls = %d, coalesced followers = %d", calls, shared)
		}
	})
}
