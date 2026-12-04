package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"product-catalog/internal/config"
	"product-catalog/internal/httpapi"
	"product-catalog/internal/kafkapipeline"
	"product-catalog/internal/observability"
	"product-catalog/internal/outbox"
	"product-catalog/internal/search"
	"product-catalog/internal/storage/postgres"
)

func kafkaOptions(cfg config.Kafka) []kgo.Opt {
	return []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.ProduceRequestTimeout(3 * time.Second),
		kgo.RecordDeliveryTimeout(4 * time.Second),
	}
}

func closeKafka(client *kgo.Client, log *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Flush(ctx); err != nil {
		log.Warn("Kafka producer flush failed", "error", err)
	}
	if err := client.LeaveGroupContext(ctx); err != nil && ctx.Err() == nil {
		log.Warn("leave Kafka consumer group", "error", err)
	}
	client.CloseAllowingRebalance()
}

func runRelay(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	m := observability.New()
	client, err := kgo.NewClient(kafkaOptions(cfg.Kafka)...)
	if err != nil {
		return err
	}
	defer closeKafka(client, log)
	primary, err := postgres.OpenPool(ctx, cfg.Primary, "primary", cfg.PoolSize, m)
	if err != nil {
		return err
	}
	defer primary.Close()
	repo := postgres.New(primary, nil, cfg.DBTimeout, false, m)
	relay := kafkapipeline.Relay{Producer: client, Topic: cfg.Kafka.Topic, Metrics: m}
	ready := func(ctx context.Context) error {
		if err := repo.Ping(ctx); err != nil {
			return err
		}
		return client.Ping(ctx)
	}
	worker := func(ctx context.Context) error {
		monitor, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			sampleOutbox(monitor, repo, log)
		}()
		outbox.Worker{
			Queue: postgres.RelayQueue{Repository: repo}, Deliver: relay.Publish,
			Logger: log, Metrics: m, Concurrency: cfg.Workers, Drain: true,
		}.Run(ctx)
		stop()
		<-done
		return nil
	}
	return serveKafkaWorker(ctx, cfg.MetricsAddr, m, ready, worker)
}

func runKafkaConsumer(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	elastic, err := search.Open(cfg.Elasticsearch, cfg.Index, nil)
	if err != nil {
		return err
	}
	m := observability.New()
	client, err := kgo.NewClient(append(kafkaOptions(cfg.Kafka),
		kgo.ConsumerGroup(cfg.Kafka.Group), kgo.ConsumeTopics(cfg.Kafka.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(),
		kgo.RebalanceTimeout(2*time.Minute), kgo.ProducerBatchMaxBytes(2<<20),
	)...)
	if err != nil {
		return err
	}
	defer closeKafka(client, log)
	consumer := kafkapipeline.Consumer{
		Client: client, Indexer: elastic, DLQ: cfg.Kafka.DLQ,
		MaxRetries: cfg.Kafka.ConsumerRetries, Metrics: m, Logger: log,
	}
	ready := func(ctx context.Context) error {
		if err := elastic.Ready(ctx); err != nil {
			return err
		}
		return client.Ping(ctx)
	}
	worker := func(ctx context.Context) error {
		for ctx.Err() == nil {
			if err := elastic.Ensure(ctx); err == nil {
				break
			} else if ctx.Err() == nil {
				log.Warn("Elasticsearch initialization failed", "error", err)
			}
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(2 * time.Second):
			}
		}
		monitor, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			kafkapipeline.SampleLag(monitor, client, cfg.Kafka.Group, cfg.Kafka.Topic, m, log)
		}()
		err := consumer.Run(ctx)
		stop()
		<-done
		return err
	}
	return serveKafkaWorker(ctx, cfg.MetricsAddr, m, ready, worker)
}

func serveKafkaWorker(ctx context.Context, addr string, metrics *observability.Metrics, ready func(context.Context) error, work func(context.Context) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		probe, stop := context.WithTimeout(r.Context(), 2*time.Second)
		defer stop()
		if ctx.Err() != nil || ready(probe) != nil {
			http.Error(w, "dependencies unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.Handle("GET /metrics", metrics.Handler())
	serverDone, workerDone := make(chan error, 1), make(chan error, 1)
	go func() { serverDone <- httpapi.Serve(ctx, addr, mux, 2*time.Second) }()
	go func() { workerDone <- work(ctx) }()
	select {
	case err := <-serverDone:
		cancel()
		return errors.Join(err, <-workerDone)
	case err := <-workerDone:
		cancel()
		return errors.Join(err, <-serverDone)
	}
}
