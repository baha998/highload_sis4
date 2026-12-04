package kafkapipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"product-catalog/internal/catalog"
	"product-catalog/internal/observability"
	"product-catalog/internal/search"
)

type ConsumerClient interface {
	Producer
	PollRecords(context.Context, int) kgo.Fetches
	CommitRecords(context.Context, ...*kgo.Record) error
	AllowRebalance()
}

type Indexer interface {
	IndexSnapshot(context.Context, int64, int64, json.RawMessage) (bool, error)
}

type Consumer struct {
	Client     ConsumerClient
	Indexer    Indexer
	DLQ        string
	MaxRetries int
	Metrics    *observability.Metrics
	Logger     *slog.Logger
}

func (c Consumer) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		fetches := c.Client.PollRecords(ctx, 1)
		var err error
		if record := fetches.RecordIter(); ctx.Err() == nil && !record.Done() {
			err = c.process(context.WithoutCancel(ctx), record.Next())
		}
		c.Client.AllowRebalance()
		if err != nil {
			// Rejoin from the last committed offset rather than skipping a record.
			return err
		}
		if err := fetches.Err(); err != nil && ctx.Err() == nil {
			c.Logger.Warn("Kafka fetch failed", "error", err)
			if delay(ctx, time.Second) != nil {
				break
			}
		}
	}
	return nil
}

func (c Consumer) process(ctx context.Context, record *kgo.Record) error {
	event, err := decodeSnapshot(record)
	if err == nil {
		err = c.index(ctx, event)
	}
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := c.deadLetter(ctx, record, err); err != nil {
			return fmt.Errorf("publish DLQ for %s/%d/%d: %w", record.Topic, record.Partition, record.Offset, err)
		}
	}
	commit, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := c.Client.CommitRecords(commit, record); err != nil {
		return fmt.Errorf("commit %s/%d/%d: %w", record.Topic, record.Partition, record.Offset, err)
	}
	return nil
}

func decodeSnapshot(record *kgo.Record) (snapshotEvent, error) {
	var event snapshotEvent
	if err := json.Unmarshal(record.Value, &event); err != nil {
		return event, fmt.Errorf("decode event: %w", err)
	}
	if event.ID < 1 || event.ProductID < 1 || event.Version < 1 || event.CreatedAt.IsZero() ||
		string(record.Key) != strconv.FormatInt(event.ProductID, 10) {
		return event, errors.New("invalid event metadata or product partition key")
	}
	var product catalog.Product
	if err := json.Unmarshal(event.Payload, &product); err != nil {
		return event, fmt.Errorf("decode product snapshot: %w", err)
	}
	if product.ID != event.ProductID || product.Version != event.Version {
		return event, errors.New("product snapshot ID or version does not match event")
	}
	return event, nil
}

func (c Consumer) index(ctx context.Context, event snapshotEvent) error {
	for attempt := 0; ; attempt++ {
		request, cancel := context.WithTimeout(ctx, 3*time.Second)
		conflict, err := c.Indexer.IndexSnapshot(request, event.ProductID, event.Version, event.Payload)
		cancel()
		if err == nil {
			if conflict {
				c.Metrics.KafkaConsume.WithLabelValues("version_conflict").Inc()
			} else {
				c.Metrics.KafkaConsume.WithLabelValues("ok").Inc()
				c.Metrics.KafkaEndToEnd.Observe(max(0, time.Since(event.CreatedAt).Seconds()))
			}
			return nil
		}
		if errors.Is(err, search.ErrInvalidSnapshot) || attempt >= c.MaxRetries {
			return err
		}
		c.Metrics.KafkaConsume.WithLabelValues("retry").Inc()
		backoff := min(2*time.Second, 100*time.Millisecond<<min(attempt, 5))
		if err := delay(ctx, min(2*time.Second, backoff+rand.N(backoff/2))); err != nil {
			return err
		}
	}
}

type deadLetter struct {
	Topic     string    `json:"original_topic"`
	Partition int32     `json:"original_partition"`
	Offset    int64     `json:"original_offset"`
	Value     []byte    `json:"value_base64"`
	Error     string    `json:"error"`
	FailedAt  time.Time `json:"failed_at"`
}

func (c Consumer) deadLetter(ctx context.Context, record *kgo.Record, failure error) error {
	message := failure.Error()
	body, err := json.Marshal(deadLetter{
		Topic: record.Topic, Partition: record.Partition, Offset: record.Offset, Value: record.Value,
		Error: message[:min(len(message), 1024)], FailedAt: time.Now().UTC(),
	})
	if err != nil {
		return err
	}
	publish, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := c.Client.ProduceSync(publish, &kgo.Record{Topic: c.DLQ, Key: record.Key, Value: body}).FirstErr(); err != nil {
		return err
	}
	c.Metrics.KafkaDLQ.Inc()
	c.Metrics.KafkaConsume.WithLabelValues("dlq").Inc()
	return nil
}

func delay(ctx context.Context, duration time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(duration):
		return nil
	}
}
