package outbox

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"product-catalog/internal/observability"
)

type testQueue struct{ acks, retries int }

func (*testQueue) Claim(context.Context, int, time.Duration) ([]Event, error) { return nil, nil }
func (q *testQueue) Ack(context.Context, Event) error                         { q.acks++; return nil }
func (q *testQueue) Retry(_ context.Context, _ Event, delay time.Duration, message string) error {
	if delay < time.Second || message == "" {
		return errors.New("invalid retry")
	}
	q.retries++
	return nil
}

func TestWorkerAckAndRetry(t *testing.T) {
	q := &testQueue{}
	fail := true
	w := Worker{Queue: q, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Metrics: observability.New(),
		Deliver: func(context.Context, Event) error {
			if fail {
				return errors.New("temporary failure")
			}
			return nil
		}}
	e := Event{ID: 1, Attempts: 1}
	w.process(context.Background(), e)
	if q.acks != 0 || q.retries != 1 {
		t.Fatalf("first attempt %+v", q)
	}
	fail = false
	w.process(context.Background(), e)
	if q.acks != 1 || q.retries != 1 {
		t.Fatalf("second attempt %+v", q)
	}
}
