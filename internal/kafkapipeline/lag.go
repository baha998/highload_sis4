package kafkapipeline

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"product-catalog/internal/observability"
)

func SampleLag(ctx context.Context, client *kgo.Client, group, topic string, metrics *observability.Metrics, logger *slog.Logger) {
	admin := kadm.NewClient(client)
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		request, cancel := context.WithTimeout(ctx, 3*time.Second)
		lags, err := admin.Lag(request, group)
		cancel()
		lag := lags[group]
		if err == nil {
			err = lag.Error()
		}
		if err != nil {
			if ctx.Err() == nil {
				logger.Warn("Kafka consumer lag sample failed", "error", err)
			}
			continue
		}
		for partition, partitionLag := range lag.Lag[topic] {
			if partitionLag.Err == nil && partitionLag.Lag >= 0 {
				metrics.KafkaLag.WithLabelValues(group, topic, strconv.FormatInt(int64(partition), 10)).Set(float64(partitionLag.Lag))
			}
		}
	}
}
