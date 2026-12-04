package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"product-catalog/internal/config"
	"product-catalog/internal/httpapi"
	"product-catalog/internal/observability"
	"product-catalog/internal/outbox"
	"product-catalog/internal/search"
	"product-catalog/internal/storage/postgres"
)

func run(ctx context.Context, log *slog.Logger) error {
	cfg, err := config.LoadIndexer()
	if err != nil {
		return err
	}
	switch cfg.IndexerMode {
	case "relay":
		return runRelay(ctx, cfg, log)
	case "kafka-consumer":
		return runKafkaConsumer(ctx, cfg, log)
	default:
		return runDirect(ctx, cfg, log)
	}
}

func runDirect(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	if cfg.Elasticsearch == "" {
		return errors.New("ELASTICSEARCH_URL is required")
	}
	elastic, err := search.Open(cfg.Elasticsearch, cfg.Index, nil)
	if err != nil {
		return err
	}
	m := observability.New()
	primary, err := postgres.OpenPool(ctx, cfg.Primary, "primary", cfg.PoolSize, m)
	if err != nil {
		return err
	}
	defer primary.Close()
	repo := postgres.New(primary, nil, cfg.DBTimeout, false, m)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	serve := make(chan error, 1)
	go func() { serve <- httpapi.Serve(ctx, cfg.MetricsAddr, m.Handler(), 2*time.Second) }()
	done := make(chan struct{})
	go func() {
		defer close(done)
		sampleOutbox(ctx, repo, log)
	}()
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for ctx.Err() == nil {
			if err := elastic.Ensure(ctx); err == nil {
				log.Info("indexer running", "workers", cfg.Workers)
				outbox.Worker{
					Queue: repo, Logger: log, Metrics: m, Concurrency: cfg.Workers,
					Deliver: func(ctx context.Context, e outbox.Event) error {
						return elastic.Index(ctx, e.ProductID, e.Version, e.Payload)
					},
				}.Run(ctx)
				return
			} else {
				log.Warn("Elasticsearch initialization failed", "error", err)
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	err = <-serve
	cancel()
	<-workerDone
	<-done
	return err
}

func sampleOutbox(ctx context.Context, repo *postgres.Repository, log *slog.Logger) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		repo.SamplePools()
		if err := repo.SampleBacklog(ctx); err != nil && ctx.Err() == nil {
			log.Warn("sample outbox backlog", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, log); err != nil {
		log.Error("indexer stopped", "error", err)
		os.Exit(1)
	}
}
