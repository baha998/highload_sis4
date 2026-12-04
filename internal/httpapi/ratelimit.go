package httpapi

import (
	"sync"
	"time"
)

type tokenBucket struct {
	mu          sync.Mutex
	last        time.Time
	rate, burst float64
	tokens      float64
}

func (b *tokenBucket) allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now()
	b.tokens = min(b.burst, b.tokens+now.Sub(b.last).Seconds()*b.rate)
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}
