package config

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

type Kafka struct {
	Brokers           []string
	Topic, DLQ, Group string
	ConsumerRetries   int
}

var kafkaTopicPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,249}$`)

func loadKafka() (Kafka, error) {
	cfg := Kafka{
		Brokers: strings.Split(env("KAFKA_BROKERS", "localhost:9092"), ","),
		Topic:   env("KAFKA_TOPIC_PRODUCTS", "product.events"),
		DLQ:     env("KAFKA_TOPIC_DLQ", "product.events.dlq"),
		Group:   env("KAFKA_CONSUMER_GROUP", "catalog-es-indexer"),
	}
	for i, broker := range cfg.Brokers {
		cfg.Brokers[i] = strings.TrimSpace(broker)
		if cfg.Brokers[i] == "" {
			return cfg, fmt.Errorf("KAFKA_BROKERS must contain nonempty broker addresses")
		}
	}
	for _, topic := range []string{cfg.Topic, cfg.DLQ} {
		if !kafkaTopicPattern.MatchString(topic) || topic == "." || topic == ".." {
			return cfg, fmt.Errorf("invalid Kafka topic %q", topic)
		}
	}
	if cfg.Topic == cfg.DLQ || strings.TrimSpace(cfg.Group) == "" {
		return cfg, fmt.Errorf("Kafka requires distinct product and DLQ topics and a nonempty consumer group")
	}
	retries, err := strconv.Atoi(env("KAFKA_CONSUMER_MAX_RETRIES", "3"))
	if err != nil || retries < 0 || retries > 8 {
		return cfg, fmt.Errorf("KAFKA_CONSUMER_MAX_RETRIES must be between 0 and 8")
	}
	cfg.ConsumerRetries = retries
	return cfg, nil
}
