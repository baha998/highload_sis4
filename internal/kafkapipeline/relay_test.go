package kafkapipeline

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"product-catalog/internal/observability"
	"product-catalog/internal/outbox"
)

type producerFunc func(context.Context, ...*kgo.Record) kgo.ProduceResults

func (f producerFunc) ProduceSync(ctx context.Context, records ...*kgo.Record) kgo.ProduceResults {
	return f(ctx, records...)
}

type relayQueue struct {
	outbox.Queue
	event      outbox.Event
	completion chan string
	cancel     context.CancelFunc
}

func (q relayQueue) Claim(context.Context, int, time.Duration) ([]outbox.Event, error) {
	return []outbox.Event{q.event}, nil
}

func (q relayQueue) Ack(context.Context, outbox.Event) error {
	q.completion <- "ack"
	q.cancel()
	return nil
}

func (q relayQueue) Retry(_ context.Context, _ outbox.Event, backoff time.Duration, reason string) error {
	if backoff < time.Second || reason == "" {
		q.completion <- "invalid retry"
	} else {
		q.completion <- "retry"
	}
	q.cancel()
	return nil
}

func TestRelayKeyAndBrokerAcknowledgement(t *testing.T) {
	for _, result := range []struct {
		want string
		err  error
	}{
		{"ack", nil},
		{"retry", errors.New("broker unavailable")},
	} {
		t.Run(result.want, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				publishing := make(chan *kgo.Record, 1)
				confirm := make(chan struct{})
				m := observability.New()
				relay := Relay{Topic: "product.events", Metrics: m, Producer: producerFunc(func(publish context.Context, records ...*kgo.Record) kgo.ProduceResults {
					publishing <- records[0]
					<-confirm
					if publish.Err() != nil {
						t.Errorf("shutdown canceled an in-flight publish: %v", publish.Err())
					}
					return kgo.ProduceResults{{Record: records[0], Err: result.err}}
				})}
				event := outbox.Event{ID: 7, ProductID: 42, Version: 3, Attempts: 1, CreatedAt: time.Now(), Payload: json.RawMessage(`{"id":42,"version":3}`)}
				queue := relayQueue{event: event, completion: make(chan string, 1), cancel: cancel}
				worker := outbox.Worker{Queue: queue, Deliver: relay.Publish, Drain: true, Concurrency: 1, Metrics: m, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
				go worker.Run(ctx)
				record := <-publishing
				synctest.Wait()
				select {
				case completed := <-queue.completion:
					t.Errorf("outbox completed before broker response: %s", completed)
				default:
				}
				cancel()
				close(confirm)
				if got := <-queue.completion; got != result.want {
					t.Errorf("outbox completion = %s, want %s", got, result.want)
				}
				snapshot, err := decodeSnapshot(record)
				if record.Topic != relay.Topic || string(record.Key) != "42" || err != nil ||
					snapshot.ID != event.ID || !snapshot.CreatedAt.Equal(event.CreatedAt) {
					t.Errorf("unexpected Kafka record: %v, snapshot: %+v, error: %v", record, snapshot, err)
				}
			})
		})
	}
}
