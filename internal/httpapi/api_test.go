package httpapi

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"product-catalog/internal/catalog"
	"product-catalog/internal/observability"
)

func TestRequestErrors(t *testing.T) {
	h := New(catalog.New(nil, nil, nil, catalog.CacheLoad{}), func(context.Context) error { return nil }, slog.New(slog.NewTextHandler(io.Discard, nil)), observability.New(), time.Second, Limits{Global: 2})
	for _, tt := range []struct {
		method, path, body, code string
		status                   int
	}{
		{"GET", "/v1/products/bad", "", "invalid_request", 400},
		{"GET", "/v1/products/7?fresh=true&fresh=false", "", "invalid_request", 400},
		{"GET", "/v1/categories/7/products?max_price=1&min_price=2", "", "invalid_request", 400},
		{"GET", "/v1/categories/7/products?cursor=broken", "", "invalid_request", 400},
		{"POST", "/v1/products", `{"sku":null}`, "invalid_request", 400},
		{"PATCH", "/v1/products/7", `{"version":1,"unknown":true}`, "invalid_request", 400},
		{"POST", "/v1/products", strings.Repeat("x", 66000), "body_too_large", 413},
		{"GET", "/v1/search", "", "unavailable", 503},
		{"DELETE", "/v1/products/1", "", "method_not_allowed", 405},
		{"GET", "/missing", "", "not_found", 404},
	} {
		t.Run(tt.method+" "+tt.path, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, tt.path, strings.NewReader(tt.body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tt.status || !strings.Contains(rec.Body.String(), tt.code) || rec.Header().Get("Content-Type") != "application/json" {
				t.Fatalf("got %d %s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestCursorScopeAndInt64Precision(t *testing.T) {
	want := catalog.Position{Price: 9223372036854775000, ID: 9223372036854775001}
	token := encodeCursor([]byte("ascending"), want)
	var next catalog.Position
	if err := decodeCursor(token, []byte("ascending"), &next); err != nil || next != want {
		t.Fatalf("%+v: %v", next, err)
	}
	if err := decodeCursor(token, []byte("descending"), &next); err == nil {
		t.Fatal("accepted cursor for different ordering")
	}
}
