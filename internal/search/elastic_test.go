package search

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"product-catalog/internal/catalog"
	"product-catalog/internal/resilience"
)

func TestVersionAwareDuplicateAndOutOfOrder(t *testing.T) {
	var mu sync.Mutex
	var stored int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Query().Get("version_type") != "external" || r.URL.Path != "/products/_doc/1" {
			t.Error("missing external version or product ID")
		}
		version, err := strconv.ParseInt(r.URL.Query().Get("version"), 10, 64)
		if err != nil {
			t.Error(err)
		}
		if version <= stored {
			w.WriteHeader(409)
			fmt.Fprint(w, `{"error":{"type":"version_conflict_engine_exception"}}`)
			return
		}
		stored = version
		w.WriteHeader(201)
	}))
	defer server.Close()
	e, err := Open(server.URL, "products", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, version := range []int64{2, 2, 1, 3} {
		if err := e.Index(context.Background(), 1, version, json.RawMessage(`{"id":1}`)); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if stored != 3 {
		t.Fatalf("last stored version = %d", stored)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestSearchCircuitFailsFastAndRecovers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		breaker := resilience.NewBreaker(1, time.Second, nil)
		elastic, err := Open("http://elasticsearch", "products", breaker)
		if err != nil {
			t.Fatal(err)
		}
		healthy, calls := false, 0
		elastic.client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			if !healthy {
				return nil, errors.New("Elasticsearch unavailable")
			}
			body := `{"hits":{"hits":[]}}`
			if r.URL.Path == "/products/_pit" {
				body = `{"id":"test-pit"}`
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
		})
		query := catalog.SearchQuery{Filter: catalog.Filter{Limit: 1}}
		for range 2 {
			if _, err := elastic.Search(t.Context(), query); !errors.Is(err, catalog.ErrUnavailable) {
				t.Fatalf("search error = %v, want dependency unavailable", err)
			}
		}
		if calls != 1 {
			t.Fatalf("HTTP calls while opening and open = %d, want 1", calls)
		}
		healthy = true
		time.Sleep(time.Second)
		for range 2 {
			if _, err := elastic.Search(t.Context(), query); err != nil {
				t.Fatalf("search after recovery: %v", err)
			}
		}
		if calls != 7 {
			t.Fatalf("HTTP calls after recovery = %d, want 7", calls)
		}
	})
}
