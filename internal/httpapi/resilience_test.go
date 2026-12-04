package httpapi

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"product-catalog/internal/catalog"
	"product-catalog/internal/observability"
)

func resilienceHandler(service *catalog.Service, metrics *observability.Metrics, limits Limits) http.Handler {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return New(service, func(context.Context) error { return nil }, logger, metrics, 5*time.Second, limits)
}

func request(handler http.Handler, method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestRateLimiterBurstAndRefill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		metrics := observability.New()
		h := resilienceHandler(nil, metrics, Limits{Global: 4, Rate: 2, Burst: 2})
		for range 2 {
			if got := request(h, "GET", "/v1/products/bad", "").Code; got != 400 {
				t.Fatalf("burst request status = %d, want 400 from handler", got)
			}
		}
		rec := request(h, "GET", "/v1/products/bad", "")
		if rec.Code != 429 || rec.Header().Get("Retry-After") != "1" {
			t.Fatalf("rate-limited response: %d, %v", rec.Code, rec.Header())
		}
		for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
			if got := request(h, "GET", path, "").Code; got != 200 {
				t.Errorf("%s status = %d, want 200", path, got)
			}
		}
		time.Sleep(500 * time.Millisecond)
		if got := request(h, "GET", "/v1/products/bad", "").Code; got != 400 {
			t.Fatalf("refilled request status = %d, want 400 from handler", got)
		}
		if scrape := request(h, "GET", "/metrics", "").Body.String(); !strings.Contains(scrape, "catalog_http_rate_limited_total 1\n") {
			t.Error("rate-limiter counter missing or incorrect")
		}
	})
}

type bulkheadRepo struct {
	catalog.Repository
	release <-chan struct{}
}

func (r bulkheadRepo) Get(_ context.Context, id int64, _ bool) (catalog.Product, error) {
	return catalog.Product{ID: id, Version: 1}, nil
}

func (r bulkheadRepo) Create(context.Context, catalog.Fields) (catalog.Product, error) {
	<-r.release
	return catalog.Product{ID: 1, Version: 1}, nil
}

type bulkheadSearch struct{ release <-chan struct{} }

func (s bulkheadSearch) Search(context.Context, catalog.SearchQuery) (catalog.Page, error) {
	<-s.release
	return catalog.Page{}, nil
}

func TestBulkheadsKeepCardRouteAvailable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		service := catalog.New(bulkheadRepo{release: release}, nil, bulkheadSearch{release}, catalog.CacheLoad{})
		h := resilienceHandler(service, observability.New(), Limits{Global: 3, Search: 1, Write: 1})
		const product = `{"sku":"sku","title":"Lamp","price":100,"category_id":1,"brand_id":1,"in_stock":true}`
		searchDone, writeDone := make(chan int, 1), make(chan int, 1)
		go func() { searchDone <- request(h, "GET", "/v1/search", "").Code }()
		go func() { writeDone <- request(h, "POST", "/v1/products", product).Code }()
		synctest.Wait()

		if got := request(h, "GET", "/v1/search", "").Code; got != 503 {
			t.Errorf("saturated search status = %d, want 503", got)
		}
		if got := request(h, "POST", "/v1/products", product).Code; got != 503 {
			t.Errorf("saturated write status = %d, want 503", got)
		}
		if got := request(h, "GET", "/v1/products/1", "").Code; got != 200 {
			t.Errorf("card status = %d, want 200", got)
		}
		close(release)
		if searchStatus, writeStatus := <-searchDone, <-writeDone; searchStatus != 200 || writeStatus != 201 {
			t.Errorf("admitted search status = %d, write status = %d", searchStatus, writeStatus)
		}
		scrape := request(h, "GET", "/metrics", "").Body.String()
		for _, pool := range []string{"search", "write"} {
			if !strings.Contains(scrape, `catalog_bulkhead_rejected_total{pool="`+pool+`"} 1`) {
				t.Errorf("missing rejection for %s", pool)
			}
		}
	})
}
