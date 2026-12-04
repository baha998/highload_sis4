package kafkapipeline

import (
	"context"
	"encoding/json"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"product-catalog/internal/observability"
	"product-catalog/internal/outbox"
)

type Producer interface {
	ProduceSync(context.Context, ...*kgo.Record) kgo.ProduceResults
}

type snapshotEvent struct {
	ID        int64           `json:"event_id"`
	ProductID int64           `json:"product_id"`
	Version   int64           `json:"product_version"`
	CreatedAt time.Time       `json:"created_at"`
	Payload   json.RawMessage `json:"payload"`
}

type Relay struct {
	Producer Producer
	Topic    string
	Metrics  *observability.Metrics
}

func (r Relay) Publish(ctx context.Context, event outbox.Event) error {
	body, err := json.Marshal(snapshotEvent{
		ID: event.ID, ProductID: event.ProductID, Version: event.Version,
		CreatedAt: event.CreatedAt.UTC(), Payload: event.Payload,
	})
	if err != nil {
		r.Metrics.KafkaPublish.WithLabelValues("error").Inc()
		return err
	}
	record := &kgo.Record{Topic: r.Topic, Key: []byte(strconv.FormatInt(event.ProductID, 10)), Value: body}
	start := time.Now()
	err = r.Producer.ProduceSync(ctx, record).FirstErr()
	r.Metrics.KafkaPublishDuration.Observe(time.Since(start).Seconds())
	result := "ok"
	if err != nil {
		result = "error"
	}
	r.Metrics.KafkaPublish.WithLabelValues(result).Inc()
	return err
}
