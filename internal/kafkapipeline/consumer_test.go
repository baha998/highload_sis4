package kafkapipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"product-catalog/internal/observability"
	"product-catalog/internal/search"
)

type indexFunc func(context.Context, int64, int64, json.RawMessage) (bool, error)

func (f indexFunc) IndexSnapshot(ctx context.Context, id, version int64, payload json.RawMessage) (bool, error) {
	return f(ctx, id, version, payload)
}

type consumerClient struct {
	ConsumerClient
	offsets  []*kgo.Record
	dead     []*kgo.Record
	calls    []string
	dlqError error
}

func (c *consumerClient) ProduceSync(_ context.Context, records ...*kgo.Record) kgo.ProduceResults {
	c.calls = append(c.calls, "dlq")
	c.dead = append(c.dead, records...)
	return kgo.ProduceResults{{Record: records[0], Err: c.dlqError}}
}

func (c *consumerClient) CommitRecords(_ context.Context, records ...*kgo.Record) error {
	c.calls = append(c.calls, "commit")
	c.offsets = append(c.offsets, records...)
	return nil
}

func TestConsumerCommitsAfterIndexOrDLQ(t *testing.T) {
	unavailable := errors.New("Elasticsearch unavailable")
	dlqUnavailable := errors.New("DLQ unavailable")
	cases := []struct {
		name      string
		malformed bool
		conflict  bool
		indexErr  error
		dlqErr    error
		calls     []string
	}{
		{name: "version conflict", conflict: true, calls: []string{"index", "commit"}},
		{name: "retry exhaustion", indexErr: unavailable, calls: []string{"index", "index", "index", "dlq", "commit"}},
		{name: "invalid snapshot", indexErr: search.ErrInvalidSnapshot, calls: []string{"index", "dlq", "commit"}},
		{name: "malformed message", malformed: true, calls: []string{"dlq", "commit"}},
		{name: "unavailable DLQ", malformed: true, dlqErr: dlqUnavailable, calls: []string{"dlq"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := &consumerClient{dlqError: tc.dlqErr}
				consumer := Consumer{Client: client, DLQ: "product.events.dlq", MaxRetries: 2, Metrics: observability.New(),
					Indexer: indexFunc(func(_ context.Context, id, version int64, _ json.RawMessage) (bool, error) {
						client.calls = append(client.calls, "index")
						if id != 42 || version != 3 {
							t.Errorf("index received product %d version %d", id, version)
						}
						return tc.conflict, tc.indexErr
					})}
				body, err := json.Marshal(snapshotEvent{ID: 7, ProductID: 42, Version: 3, CreatedAt: time.Now(), Payload: json.RawMessage(`{"id":42,"version":3}`)})
				if err != nil {
					t.Fatal(err)
				}
				if tc.malformed {
					body = []byte{0xff, 0x01}
				}
				record := &kgo.Record{Topic: "product.events", Key: []byte("42"), Value: body, Partition: 2, Offset: 13}
				if err := consumer.process(t.Context(), record); !errors.Is(err, tc.dlqErr) {
					t.Fatalf("process returned %v, want %v", err, tc.dlqErr)
				}
				if !slices.Equal(client.calls, tc.calls) {
					t.Fatalf("calls %v, want %v", client.calls, tc.calls)
				}
				if len(client.offsets) != 0 && client.offsets[0] != record {
					t.Error("committed a different record")
				}
				if len(client.dead) != 0 {
					dlq := client.dead[0]
					var envelope deadLetter
					if err := json.Unmarshal(dlq.Value, &envelope); err != nil ||
						dlq.Topic != consumer.DLQ || !bytes.Equal(dlq.Key, record.Key) || !bytes.Equal(envelope.Value, record.Value) ||
						envelope.Topic != record.Topic || envelope.Partition != record.Partition || envelope.Offset != record.Offset ||
						envelope.Error == "" || envelope.FailedAt.IsZero() {
						t.Fatalf("invalid DLQ record: %+v, envelope: %+v, error: %v", dlq, envelope, err)
					}
				}
			})
		})
	}
}
