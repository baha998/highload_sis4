package integration

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"product-catalog/internal/catalog"
	"product-catalog/internal/httpapi"
	"product-catalog/internal/observability"
	"product-catalog/internal/outbox"
	"product-catalog/internal/storage/postgres"
	"product-catalog/migrations"
)

func databaseURL(t *testing.T, uri, db string) string {
	t.Helper()
	u, err := url.Parse(uri)
	if err != nil || u.Host == "" {
		t.Fatalf("provide a PostgreSQL URL: %v", err)
	}
	u.Path = "/" + db
	return u.String()
}

func lab(t *testing.T) (context.Context, *pgxpool.Pool, *postgres.Repository, string) {
	t.Helper()
	uri := os.Getenv("TEST_DATABASE_URL")
	if uri == "" {
		t.Skip("TEST_DATABASE_URL is required for PostgreSQL integration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	admin, err := pgx.Connect(ctx, databaseURL(t, uri, "postgres"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close(context.Background()) })
	name := "sis3_test_" + strings.ToLower(rand.Text()[:12])
	identifier := pgx.Identifier{name}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+identifier); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 8*time.Second)
		defer stop()
		if _, err := admin.Exec(c, "DROP DATABASE "+identifier+" WITH (FORCE)"); err != nil {
			t.Error(err)
		}
	})
	source := databaseURL(t, uri, name)
	migration, err := pgx.Connect(ctx, source)
	if err != nil {
		t.Fatal(err)
	}
	if err = migrations.Apply(ctx, migration, 2); err != nil {
		migration.Close(ctx)
		t.Fatal(err)
	}
	migration.Close(ctx)
	pool, err := postgres.OpenPool(ctx, source, "test", 8, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	execSQL(t, ctx, pool, `INSERT INTO categories(name) VALUES('Root');
		INSERT INTO categories(parent_id,name) VALUES(1,'Child');
		INSERT INTO brands(name) VALUES('Brand');`)
	return ctx, pool, postgres.New(pool, nil, 2*time.Second, true, nil), name
}

func execSQL(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sql string) {
	t.Helper()
	if _, err := pool.Exec(ctx, sql, pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatal(err)
	}
}

func product(sku string) catalog.Fields {
	return catalog.Fields{SKU: sku, Title: "Test product", Description: "A description", CategoryID: 2, BrandID: 1, Price: 120, InStock: true}
}

func create(t *testing.T, ctx context.Context, s *catalog.Service, sku string) catalog.Product {
	t.Helper()
	p, err := s.Create(ctx, product(sku))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestCatalogHTTPAndPagination(t *testing.T) {
	ctx, _, repo, _ := lab(t)
	service := catalog.New(repo, nil, nil, catalog.CacheLoad{})
	h := httpapi.New(service, repo.Ping, slog.New(slog.NewTextHandler(io.Discard, nil)), observability.New(), time.Second, httpapi.Limits{Global: 5})
	request := func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		return w
	}
	p := create(t, ctx, service, "SKU-1")
	other := create(t, ctx, service, "SKU-2")
	w := request("/v1/products/1?fresh=true")
	var got catalog.Product
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &got) != nil || got.ID != p.ID || got.Price != 120 {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	if w := request("/v1/products/10000"); w.Code != 404 {
		t.Fatalf("missing status: %d", w.Code)
	}
	if w := request("/v1/categories"); w.Code != 200 || !strings.Contains(w.Body.String(), `"name":"Child"`) {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	path := "/v1/categories/2/products?limit=1&in_stock=true&brand_id=1"
	w = request(path)
	var first, second catalog.Page
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &first) != nil || len(first.Items) != 1 || first.Items[0].ID != p.ID || first.NextCursor == "" {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	w = request(path + "&cursor=" + first.NextCursor)
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &second) != nil || len(second.Items) != 1 || second.Items[0].ID != other.ID || second.NextCursor != "" {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	if w = request(path + "&sort=price_desc&cursor=" + first.NextCursor); w.Code != 400 {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
}

func TestOptimisticLockAndAtomicOutbox(t *testing.T) {
	ctx, pool, repo, _ := lab(t)
	s := catalog.New(repo, nil, nil, catalog.CacheLoad{})
	p := create(t, ctx, s, "race")
	var wg sync.WaitGroup
	start := make(chan struct{})
	results := make(chan error, 8)
	for i := range 8 {
		wg.Go(func() {
			<-start
			price := p.Price + int64(i) + 1
			_, err := s.Update(ctx, p.ID, catalog.Patch{Version: p.Version, Price: &price})
			results <- err
		})
	}
	close(start)
	wg.Wait()
	close(results)
	success := 0
	for err := range results {
		if err == nil {
			success++
		} else if !errors.Is(err, catalog.ErrConflict) {
			t.Fatal(err)
		}
	}
	if success != 1 {
		t.Fatalf("successful updates: %d", success)
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM outbox").Scan(&count); err != nil || count != 2 {
		t.Fatalf("events=%d, %v", count, err)
	}
	execSQL(t, ctx, pool, "ALTER TABLE outbox ADD CONSTRAINT fault_injection CHECK (false) NOT VALID")
	if _, err := s.Create(ctx, product("fail")); err == nil {
		t.Fatal("create committed with failed outbox")
	}
	price := int64(999)
	if _, err := s.Update(ctx, p.ID, catalog.Patch{Version: 2, Price: &price}); err == nil {
		t.Fatal("update committed with failed outbox")
	}
	current, err := s.Get(ctx, p.ID, true)
	if err != nil || current.Version != 2 || current.Price == price {
		t.Fatalf("%+v, %v", current, err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM products").Scan(&count); err != nil || count != 1 {
		t.Fatalf("products=%d, %v", count, err)
	}
}

func TestLeaseCrashRecoveryAndFencing(t *testing.T) {
	ctx, pool, repo, _ := lab(t)
	s := catalog.New(repo, nil, nil, catalog.CacheLoad{})
	create(t, ctx, s, "claim")
	claim := func(n int) int {
		events, err := repo.Claim(ctx, n, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return len(events)
	}
	first, err := repo.Claim(ctx, 4, time.Minute)
	if err != nil || len(first) != 1 {
		t.Fatalf("%v, %v", first, err)
	}
	if n := claim(1); n != 0 {
		t.Fatalf("leased events reclaimed: %d", n)
	}
	execSQL(t, ctx, pool, "UPDATE outbox SET leased_until=now()-interval '1 second'")
	second, err := repo.Claim(ctx, 4, time.Minute)
	if err != nil || len(second) != 1 || second[0].ID != first[0].ID || second[0].Attempts != 2 {
		t.Fatalf("%v, %v", second, err)
	}
	if repo.Ack(ctx, first[0]) == nil {
		t.Fatal("stale lease acknowledged the event")
	}
	if err := repo.Retry(ctx, second[0], time.Minute, "temporary"); err != nil {
		t.Fatal(err)
	}
	if claim(1) != 0 {
		t.Fatal("retried event ignored its delay")
	}
	execSQL(t, ctx, pool, "UPDATE outbox SET available_at=now()-interval '1 second'")
	third, err := repo.Claim(ctx, 4, time.Minute)
	if err != nil || len(third) != 1 {
		t.Fatalf("%v, %v", third, err)
	}
	if err := repo.Ack(ctx, third[0]); err != nil {
		t.Fatal(err)
	}
	if claim(1) != 0 {
		t.Fatal("processed event returned")
	}
}

func TestRelayClaimsProductVersionsInOrder(t *testing.T) {
	ctx, pool, repo, _ := lab(t)
	service := catalog.New(repo, nil, nil, catalog.CacheLoad{})
	first := create(t, ctx, service, "ordered-relay")
	price := first.Price + 1
	next, err := service.Update(ctx, first.ID, catalog.Patch{Version: first.Version, Price: &price})
	if err != nil {
		t.Fatal(err)
	}
	other := create(t, ctx, service, "independent-relay")
	relay := postgres.RelayQueue{Repository: repo}
	claim := func(limit int) []outbox.Event {
		t.Helper()
		events, err := relay.Claim(ctx, limit, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return events
	}
	claimed := claim(1)
	if len(claimed) != 1 || claimed[0].ProductID != first.ID || claimed[0].Version != first.Version || claimed[0].CreatedAt.IsZero() {
		t.Fatalf("unexpected first claim: %v", claimed)
	}
	if independent := claim(4); len(independent) != 1 || independent[0].ProductID != other.ID {
		t.Fatalf("only the independent product should be claimable: %v", independent)
	}
	if err := relay.Retry(ctx, claimed[0], time.Minute, "broker unavailable"); err != nil {
		t.Fatal(err)
	}
	if events := claim(4); len(events) != 0 {
		t.Fatalf("newer version overtook a delayed predecessor: %v", events)
	}
	if _, err := pool.Exec(ctx, "UPDATE outbox SET available_at=now() WHERE id=$1", claimed[0].ID); err != nil {
		t.Fatal(err)
	}
	retried := claim(4)
	if len(retried) != 1 || retried[0].ID != claimed[0].ID {
		t.Fatalf("unexpected retry claim: %v", retried)
	}
	if err := relay.Ack(ctx, retried[0]); err != nil {
		t.Fatal(err)
	}
	if events := claim(4); len(events) != 1 || events[0].ProductID != first.ID || events[0].Version != next.Version {
		t.Fatalf("next product version did not become claimable: %v", events)
	}
}

func TestUnsafeWatermarkSkipsLateCommit(t *testing.T) {
	ctx, pool, repo, _ := lab(t)
	s := catalog.New(repo, nil, nil, catalog.CacheLoad{})
	a := create(t, ctx, s, "watermark-a")
	b := create(t, ctx, s, "watermark-b")
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	insert := `INSERT INTO outbox(product_id,product_version,event_type,payload)
	         VALUES($1,2,'product.upserted','{}') RETURNING id`
	var low, high int64
	if err := tx.QueryRow(ctx, insert, a.ID).Scan(&low); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, insert, b.ID).Scan(&high); err != nil {
		t.Fatal(err)
	}
	if low >= high {
		t.Fatal("unexpected sequence order")
	}
	var checkpoint int64
	if err := pool.QueryRow(ctx, "SELECT max(id) FROM outbox").Scan(&checkpoint); err != nil || checkpoint != high {
		t.Fatalf("checkpoint=%d, %v", checkpoint, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var skipped bool
	if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT FROM outbox WHERE id=$1 AND id<=$2 AND processed_at IS NULL)", low, checkpoint).Scan(&skipped); err != nil || !skipped {
		t.Fatalf("skipped=%v, %v", skipped, err)
	}
	events, err := repo.Claim(ctx, 20, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range events {
		if e.ID == low {
			return
		}
	}
	t.Fatal("pending scan missed late commit")
}

func TestPartitionRetentionSafety(t *testing.T) {
	ctx, pool, repo, _ := lab(t)
	p := create(t, ctx, catalog.New(repo, nil, nil, catalog.CacheLoad{}), "retention")
	sql, err := os.ReadFile("../../benchmarks/sql/partitions.sql")
	if err != nil {
		t.Fatal(err)
	}
	execSQL(t, ctx, pool, string(sql))
	execSQL(t, ctx, pool, `CREATE TABLE outbox_lab.events (
		LIKE outbox INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING IDENTITY,
		PRIMARY KEY (id,created_at)
	) PARTITION BY RANGE(created_at);
	SELECT outbox_lab.ensure_partitions('2025-12-29','2026-01-10','weekly');`)
	call := func(name string) bool {
		t.Helper()
		var removed bool
		err := pool.QueryRow(ctx, "SELECT outbox_lab.drop_expired($1::name,'2026-01-05 00:00:00+00')", name).Scan(&removed)
		if err != nil {
			t.Fatal(err)
		}
		return removed
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `INSERT INTO outbox_lab.events(product_id,product_version,event_type,payload,created_at)
		VALUES($1,1,'product.upserted','{}','2026-01-04 23:59:59+00')`, p.ID); err != nil {
		t.Fatal(err)
	}
	type result struct {
		deleted bool
		err     error
	}
	drop := make(chan result, 1)
	go func() {
		var deleted bool
		err := pool.QueryRow(ctx, "SELECT outbox_lab.drop_expired('events_20251229','2026-01-05 00:00:00+00')").Scan(&deleted)
		drop <- result{deleted, err}
	}()
	select {
	case early := <-drop:
		t.Fatalf("cleanup finished before writer committed: %+v", early)
	case <-time.After(80 * time.Millisecond):
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	out := <-drop
	if out.err != nil || out.deleted {
		t.Fatalf("removed pending partition: %+v", out)
	}
	if call("events_20260105") {
		t.Fatal("removed unexpired partition")
	}
	execSQL(t, ctx, pool, "UPDATE outbox_lab.events SET processed_at=statement_timestamp()")
	if !call("events_20251229") {
		t.Fatal("fully processed expired partition was retained")
	}
}

func TestReplicaRouting(t *testing.T) {
	standbyURI := os.Getenv("TEST_REPLICA_URL")
	if standbyURI == "" {
		t.Skip("TEST_REPLICA_URL is required")
	}
	ctx, pool, writer, name := lab(t)
	replica, err := postgres.OpenPool(ctx, databaseURL(t, standbyURI, name), "replica", 4, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(replica.Close)
	s := catalog.New(writer, nil, nil, catalog.CacheLoad{})
	p := create(t, ctx, s, "freshness")
	routed := postgres.New(pool, replica, time.Second, true, nil)
	eventually(t, func() bool {
		if routed.ProbeReplica(ctx, time.Second) != nil {
			return false
		}
		var version int64
		return replica.QueryRow(ctx, "SELECT version FROM products WHERE id=$1", p.ID).Scan(&version) == nil && version == 1
	})
	execSQL(t, ctx, replica, "SELECT pg_wal_replay_pause()")
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		_, _ = replica.Exec(c, "SELECT pg_wal_replay_resume()")
	})
	eventually(t, func() bool {
		var paused string
		return replica.QueryRow(ctx, "SELECT pg_get_wal_replay_pause_state()").Scan(&paused) == nil && paused == "paused"
	})
	price := int64(400)
	if _, err := s.Update(ctx, p.ID, catalog.Patch{Version: 1, Price: &price}); err != nil {
		t.Fatal(err)
	}
	fresh, err := routed.Get(ctx, p.ID, true)
	if err != nil || fresh.Price != price {
		t.Fatalf("fresh %+v %v", fresh, err)
	}
	eventual, err := routed.Get(ctx, p.ID, false)
	if err != nil || eventual.Version != 1 {
		t.Fatalf("replica %+v %v", eventual, err)
	}
	eventually(t, func() bool { return routed.ProbeReplica(ctx, time.Millisecond) != nil })
	fallback, err := routed.Get(ctx, p.ID, false)
	if err != nil || fallback.Price != price {
		t.Fatalf("fallback %+v %v", fallback, err)
	}
	noFallback := postgres.New(pool, replica, time.Second, false, nil)
	if _, err := noFallback.Get(ctx, p.ID, false); !errors.Is(err, catalog.ErrUnavailable) {
		t.Fatalf("missing unavailable: %v", err)
	}
	execSQL(t, ctx, replica, "SELECT pg_wal_replay_resume()")
	eventually(t, func() bool {
		if routed.ProbeReplica(ctx, time.Second) != nil {
			return false
		}
		current, err := routed.Get(ctx, p.ID, false)
		return err == nil && current.Price == price
	})
}

func eventually(t *testing.T, check func() bool) {
	t.Helper()
	until := time.Now().Add(8 * time.Second)
	for time.Now().Before(until) {
		if check() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("condition did not become true")
}

func TestPgBouncerCompatibility(t *testing.T) {
	dsn := os.Getenv("TEST_PGBOUNCER_URL")
	if dsn == "" {
		t.Skip("TEST_PGBOUNCER_URL is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := postgres.OpenPool(ctx, dsn, "bouncer", 5, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	repo := postgres.New(pool, nil, time.Second, false, nil)
	service := catalog.New(repo, nil, nil, catalog.CacheLoad{})
	var category, brand int64
	nonce := rand.Text()
	if err := pool.QueryRow(ctx, "INSERT INTO categories(name) VALUES($1) RETURNING id", nonce).Scan(&category); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "INSERT INTO brands(name) VALUES($1) RETURNING id", nonce).Scan(&brand); err != nil {
		t.Fatal(err)
	}
	defer pool.Exec(ctx, "DELETE FROM categories WHERE id=$1", category)
	defer pool.Exec(ctx, "DELETE FROM brands WHERE id=$1", brand)
	f := product(nonce)
	f.CategoryID, f.BrandID = category, brand
	f.Images = []string{"https://example.test/photo"}
	f.Attributes = map[string]string{"color": "green"}
	p, err := service.Create(ctx, f)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Exec(ctx, "DELETE FROM products WHERE id=$1", p.ID)
	defer pool.Exec(ctx, "DELETE FROM outbox WHERE product_id=$1", p.ID)
	q, err := service.Get(ctx, p.ID, true)
	if err != nil || q.SKU != nonce || q.Attributes["color"] != "green" || len(q.Images) != 1 {
		t.Fatalf("get through pooler: %+v %v", q, err)
	}
	price := int64(900)
	next, err := service.Update(ctx, p.ID, catalog.Patch{Version: 1, Price: &price})
	if err != nil || next.Version != 2 {
		t.Fatalf("update through pooler: %+v %v", next, err)
	}
}
