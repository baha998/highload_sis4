package resilience

import (
	"sync"
	"time"
)

type State uint8

const (
	Closed State = iota
	Open
	HalfOpen
)

func (s State) String() string {
	switch s {
	case Open:
		return "open"
	case HalfOpen:
		return "half_open"
	default:
		return "closed"
	}
}

type Outcome uint8

const (
	Success Outcome = iota
	Failure
	Ignore
)

type Breaker struct {
	mu           sync.Mutex
	state        State
	generation   uint64
	failures     int
	retryAt      time.Time
	probing      bool
	threshold    int
	openFor      time.Duration
	onTransition func(State, State)
}

// The transition observer runs under the breaker lock and must not call the breaker.
func NewBreaker(threshold int, openFor time.Duration, onTransition func(State, State)) *Breaker {
	return &Breaker{threshold: threshold, openFor: openFor, onTransition: onTransition}
}

// Allow returns a completion function that must be called once for each admitted operation.
func (b *Breaker) Allow() (complete func(Outcome), ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == Open {
		if time.Now().Before(b.retryAt) {
			return nil, false
		}
		b.transition(HalfOpen)
	}
	if b.state == HalfOpen {
		if b.probing {
			return nil, false
		}
		b.probing = true
	}
	generation := b.generation
	return func(outcome Outcome) { b.complete(generation, outcome) }, true
}

func (b *Breaker) complete(generation uint64, outcome Outcome) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if generation != b.generation {
		return
	}
	b.probing = false
	switch outcome {
	case Success:
		b.failures = 0
		if b.state == HalfOpen {
			b.transition(Closed)
		}
	case Failure:
		b.failures++
		if b.state == HalfOpen || b.failures >= b.threshold {
			b.retryAt = time.Now().Add(b.openFor)
			b.transition(Open)
		}
	}
}

func (b *Breaker) transition(next State) {
	previous := b.state
	b.state = next
	b.generation++
	if b.onTransition != nil {
		b.onTransition(previous, next)
	}
}
