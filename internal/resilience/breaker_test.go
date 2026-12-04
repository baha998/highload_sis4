package resilience

import (
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func TestBreakerTransitions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var states []State
		breaker := NewBreaker(2, time.Second, func(_, to State) { states = append(states, to) })
		allow := func() func(Outcome) {
			t.Helper()
			done, ok := breaker.Allow()
			if !ok {
				t.Fatal("operation was rejected")
			}
			return done
		}
		rejected := func() {
			t.Helper()
			if _, ok := breaker.Allow(); ok {
				t.Fatal("operation was admitted")
			}
		}
		allow()(Failure)
		allow()(Success)
		allow()(Failure)
		stale := allow()
		allow()(Failure)
		rejected()
		stale(Success)
		rejected()

		time.Sleep(time.Second)
		probe := allow()
		rejected()
		probe(Ignore)
		allow()(Failure)
		rejected()

		time.Sleep(time.Second)
		allow()(Success)
		allow()(Success)
		want := []State{Open, HalfOpen, Open, HalfOpen, Closed}
		if !slices.Equal(states, want) {
			t.Fatalf("states = %v, want %v", states, want)
		}
	})
}
