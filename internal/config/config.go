package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	Addr, MetricsAddr, Primary, Replica, Redis, Elasticsearch, Index string
	CacheNamespace                                                   string
	PoolSize                                                         int32
	ReplicaFallback                                                  bool
	ReplicaMaxLag                                                    time.Duration
	DBTimeout, RequestTimeout, CacheTTL                              time.Duration
	MaxInFlight                                                      int
	MaxSearchInFlight, MaxWriteInFlight                              int
	RateLimitRPS, RateLimitBurst                                     int
	BreakerFailures                                                  int
	BreakerOpenTimeout                                               time.Duration
	Workers                                                          int
	IndexerMode                                                      string
	Kafka                                                            Kafka
}

func env(name, defaultValue string) string {
	if value, ok := os.LookupEnv(name); ok {
		return value
	}
	return defaultValue
}

func Load() (Config, error) {
	c := Config{
		Addr:        env("HTTP_ADDR", ":8080"),
		MetricsAddr: env("WORKER_METRICS_ADDR", ":9091"),
		Primary:     env("PRIMARY_DATABASE_URL", "postgres://catalog:catalog@localhost:5432/catalog?sslmode=disable"),
		Replica:     os.Getenv("REPLICA_DATABASE_URL"), Redis: os.Getenv("REDIS_URL"),
		Elasticsearch: os.Getenv("ELASTICSEARCH_URL"), Index: env("ELASTICSEARCH_INDEX", "catalog-products-v1"),
		CacheNamespace: env("CACHE_KEY_NAMESPACE", "catalog"),
	}
	var err error
	c.ReplicaFallback, err = strconv.ParseBool(env("REPLICA_FALLBACK", "true"))
	if err != nil {
		return c, fmt.Errorf("REPLICA_FALLBACK: %w", err)
	}
	for _, setting := range []struct {
		name, defaultValue string
		target             *time.Duration
	}{
		{"DB_TIMEOUT", "800ms", &c.DBTimeout}, {"REQUEST_TIMEOUT", "3s", &c.RequestTimeout},
		{"REPLICA_MAX_LAG", "2s", &c.ReplicaMaxLag}, {"CACHE_TTL", "30s", &c.CacheTTL},
		{"CIRCUIT_BREAKER_OPEN_TIMEOUT", "5s", &c.BreakerOpenTimeout},
	} {
		d, err := time.ParseDuration(env(setting.name, setting.defaultValue))
		if err != nil || d <= 0 {
			return c, fmt.Errorf("%s must be a positive duration", setting.name)
		}
		*setting.target = d
	}
	var poolSize int
	for _, setting := range []struct {
		name, defaultValue string
		min, max           int
		target             *int
	}{
		{"DB_POOL_SIZE", "20", 1, 1000, &poolSize},
		{"MAX_IN_FLIGHT", "512", 1, 50000, &c.MaxInFlight},
		{"INDEXER_WORKERS", "4", 1, 64, &c.Workers},
		{"RATE_LIMIT_RPS", "0", 0, 1000000, &c.RateLimitRPS},
		{"RATE_LIMIT_BURST", "100", 1, 1000000, &c.RateLimitBurst},
		{"CIRCUIT_BREAKER_FAILURE_THRESHOLD", "5", 1, 1000, &c.BreakerFailures},
	} {
		n, err := strconv.Atoi(env(setting.name, setting.defaultValue))
		if err != nil || n < setting.min || n > setting.max {
			return c, fmt.Errorf("%s must be between %d and %d", setting.name, setting.min, setting.max)
		}
		*setting.target = n
	}
	defaultSearch := min(64, max(1, (c.MaxInFlight-1)/2))
	c.MaxSearchInFlight, err = routeLimit("MAX_SEARCH_IN_FLIGHT", defaultSearch, c.MaxInFlight)
	if err != nil {
		return c, err
	}
	defaultWrite := min(8, max(1, c.MaxInFlight-1-c.MaxSearchInFlight))
	c.MaxWriteInFlight, err = routeLimit("MAX_WRITE_IN_FLIGHT", defaultWrite, c.MaxInFlight)
	if err != nil {
		return c, err
	}
	if c.MaxInFlight >= 3 && c.MaxSearchInFlight+c.MaxWriteInFlight >= c.MaxInFlight {
		return c, fmt.Errorf("MAX_SEARCH_IN_FLIGHT and MAX_WRITE_IN_FLIGHT must leave capacity within MAX_IN_FLIGHT for other routes")
	}
	c.PoolSize = int32(poolSize)
	if c.Primary == "" || c.CacheTTL > time.Hour || c.RequestTimeout > time.Minute {
		return c, fmt.Errorf("primary URL is required, cache TTL must be at most one hour and request timeout at most one minute")
	}
	return c, nil
}

func routeLimit(name string, defaultLimit, globalLimit int) (int, error) {
	value := os.Getenv(name)
	if value == "" {
		return defaultLimit, nil
	}
	limit, err := strconv.Atoi(value)
	if err != nil || limit < 1 || limit > globalLimit {
		return 0, fmt.Errorf("%s must be between 1 and %d", name, globalLimit)
	}
	return limit, nil
}

func LoadIndexer() (Config, error) {
	cfg, err := Load()
	if err != nil {
		return cfg, err
	}
	cfg.IndexerMode = env("INDEXER_MODE", "direct")
	switch cfg.IndexerMode {
	case "direct":
		return cfg, nil
	case "relay", "kafka-consumer":
		cfg.Kafka, err = loadKafka()
		return cfg, err
	default:
		return cfg, fmt.Errorf("INDEXER_MODE must be direct, relay, or kafka-consumer")
	}
}
