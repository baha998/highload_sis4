package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"product-catalog/internal/outbox"
)

const claimWhere = `WITH candidates AS (
	SELECT pending.id FROM outbox pending
	WHERE pending.processed_at IS NULL AND pending.available_at<=statement_timestamp()
	  AND (pending.leased_until IS NULL OR pending.leased_until<=statement_timestamp())
`

const earlierUnpublished = `AND NOT EXISTS (
	SELECT 1 FROM outbox earlier
	WHERE earlier.product_id=pending.product_id AND earlier.product_version<pending.product_version
	  AND earlier.processed_at IS NULL
)`

const claimUpdate = `
	ORDER BY pending.id LIMIT $1 FOR UPDATE OF pending SKIP LOCKED
)
UPDATE outbox o SET leased_until=statement_timestamp()+($2::bigint * interval '1 millisecond'),
    lease_token=gen_random_uuid(), attempts=o.attempts+1
FROM candidates c WHERE o.id=c.id
RETURNING o.id,o.product_id,o.product_version,o.attempts,o.payload,o.lease_token::text,o.created_at`

func (r *Repository) Claim(ctx context.Context, n int, lease time.Duration) ([]outbox.Event, error) {
	return r.claim(ctx, claimWhere+claimUpdate, n, lease)
}

type RelayQueue struct{ *Repository }

func (r RelayQueue) Claim(ctx context.Context, n int, lease time.Duration) ([]outbox.Event, error) {
	return r.claim(ctx, claimWhere+earlierUnpublished+claimUpdate, n, lease)
}

func (r *Repository) claim(ctx context.Context, query string, n int, lease time.Duration) ([]outbox.Event, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	rows, err := r.primary.Query(ctx, query, n, lease.Milliseconds())
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (outbox.Event, error) {
		var e outbox.Event
		err := row.Scan(&e.ID, &e.ProductID, &e.Version, &e.Attempts, &e.Payload, &e.Token, &e.CreatedAt)
		return e, err
	})
}

func (r *Repository) Ack(ctx context.Context, e outbox.Event) error {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	tag, err := r.primary.Exec(ctx, `UPDATE outbox SET processed_at=statement_timestamp(),lease_token=NULL,leased_until=NULL,last_error=NULL
		WHERE id=$1 AND lease_token=$2::uuid AND processed_at IS NULL`, e.ID, e.Token)
	if err == nil && tag.RowsAffected() != 1 {
		return fmt.Errorf("event %d lease changed", e.ID)
	}
	return err
}

func (r *Repository) Retry(ctx context.Context, e outbox.Event, delay time.Duration, message string) error {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	tag, err := r.primary.Exec(ctx, `UPDATE outbox SET available_at=statement_timestamp()+($3::bigint * interval '1 millisecond'),
		lease_token=NULL,leased_until=NULL,last_error=$4 WHERE id=$1 AND lease_token=$2::uuid AND processed_at IS NULL`, e.ID, e.Token, delay.Milliseconds(), message)
	if err == nil && tag.RowsAffected() != 1 {
		return fmt.Errorf("event %d lease changed", e.ID)
	}
	return err
}

func (r *Repository) SampleBacklog(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	var count int64
	err := r.primary.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE processed_at IS NULL").Scan(&count)
	if err == nil && r.metrics != nil {
		r.metrics.Backlog.Set(float64(count))
	}
	return err
}
