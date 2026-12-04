package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"product-catalog/internal/catalog"
	"product-catalog/internal/observability"
)

type API struct {
	catalog     *catalog.Service
	ready       func(context.Context) error
	logger      *slog.Logger
	metrics     *observability.Metrics
	timeout     time.Duration
	slots       chan struct{}
	searchSlots chan struct{}
	writeSlots  chan struct{}
	rate        *tokenBucket
}

type Limits struct {
	Global, Search, Write int
	Rate, Burst           int
}

func New(service *catalog.Service, ready func(context.Context) error, logger *slog.Logger, m *observability.Metrics, timeout time.Duration, limits Limits) http.Handler {
	a := &API{
		catalog: service, ready: ready, logger: logger, metrics: m, timeout: timeout,
		slots: make(chan struct{}, limits.Global),
	}
	if limits.Search > 0 {
		a.searchSlots = make(chan struct{}, limits.Search)
	}
	if limits.Write > 0 {
		a.writeSlots = make(chan struct{}, limits.Write)
	}
	if limits.Rate > 0 {
		a.rate = &tokenBucket{rate: float64(limits.Rate), burst: float64(limits.Burst), tokens: float64(limits.Burst), last: time.Now()}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/products/{id}", a.get)
	mux.HandleFunc("GET /v1/categories", a.categories)
	mux.HandleFunc("GET /v1/categories/{id}/products", a.list)
	mux.HandleFunc("GET /v1/search", a.search)
	mux.HandleFunc("POST /v1/products", a.create)
	mux.HandleFunc("PATCH /v1/products/{id}", a.update)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { respond(w, 200, map[string]string{"status": "ok"}) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := a.ready(r.Context()); err != nil {
			a.fail(w, r, fmt.Errorf("%w: %v", catalog.ErrUnavailable, err))
			return
		}
		respond(w, 200, map[string]string{"status": "ready"})
	})
	mux.Handle("GET /metrics", m.Handler())
	return a.instrument(mux)
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
		w.ResponseWriter.WriteHeader(status)
	}
}

func (w *statusWriter) Write(data []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(data)
}

func (a *API) instrument(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w}
		_, route := mux.Handler(r)
		if route == "" {
			route = "unmatched"
		}
		method := r.Method
		switch method {
		case "GET", "HEAD", "POST", "PATCH":
		default:
			method = "other"
		}
		defer func() {
			status := strconv.Itoa(sw.status)
			a.metrics.HTTP.WithLabelValues(route, method, status).Inc()
			a.metrics.HTTPLatency.WithLabelValues(route, method).Observe(time.Since(start).Seconds())
			if sw.status >= 400 {
				a.metrics.HTTPErrors.WithLabelValues(route, status).Inc()
			}
		}()
		ctx, cancel := context.WithTimeout(r.Context(), a.timeout)
		defer cancel()
		r = r.WithContext(ctx)
		if r.URL.Path == "/metrics" || r.URL.Path == "/healthz" || r.URL.Path == "/readyz" {
			mux.ServeHTTP(sw, r)
			return
		}
		if a.rate != nil && !a.rate.allow() {
			a.metrics.RateLimited.Inc()
			sw.Header().Set("Retry-After", "1")
			problem(sw, http.StatusTooManyRequests, "rate_limited", "request rate limit exceeded")
			return
		}
		if route == "unmatched" {
			// ServeMux determines 404 versus 405 and the Allow header.
			mux.ServeHTTP(unmatchedWriter{sw}, r)
			return
		}
		var slots chan struct{}
		var pool string
		switch route {
		case "GET /v1/search":
			slots, pool = a.searchSlots, "search"
		case "POST /v1/products", "PATCH /v1/products/{id}":
			slots, pool = a.writeSlots, "write"
		}
		if slots != nil {
			if !a.acquire(sw, slots, pool) {
				return
			}
			defer func() { <-slots }()
		}
		if !a.acquire(sw, a.slots, "global") {
			return
		}
		defer func() { <-a.slots }()
		mux.ServeHTTP(sw, r)
	})
}

func (a *API) acquire(w http.ResponseWriter, slots chan struct{}, pool string) bool {
	select {
	case slots <- struct{}{}:
		return true
	default:
		a.metrics.BulkheadReject.WithLabelValues(pool).Inc()
		problem(w, http.StatusServiceUnavailable, "unavailable", "service temporarily unavailable")
		return false
	}
}

type unmatchedWriter struct{ *statusWriter }

func (w unmatchedWriter) WriteHeader(status int) {
	switch status {
	case http.StatusMethodNotAllowed:
		problem(w.statusWriter, status, "method_not_allowed", "method not allowed")
	case http.StatusNotFound:
		problem(w.statusWriter, status, "not_found", "resource not found")
	default:
		w.statusWriter.WriteHeader(status)
	}
}

func (w unmatchedWriter) Write(b []byte) (int, error) {
	if w.status == 404 || w.status == 405 {
		return len(b), nil
	}
	return w.statusWriter.Write(b)
}

func respond(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func problem(w http.ResponseWriter, status int, code, message string) {
	respond(w, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}

func (a *API) fail(w http.ResponseWriter, r *http.Request, err error) {
	var tooLarge *http.MaxBytesError
	var pg *pgconn.PgError
	var network net.Error
	switch {
	case errors.As(err, &tooLarge):
		problem(w, 413, "body_too_large", "request body exceeds 64 KiB")
	case errors.Is(err, catalog.ErrInvalid):
		problem(w, 400, "invalid_request", err.Error())
	case errors.Is(err, catalog.ErrNotFound):
		problem(w, 404, "not_found", "resource not found")
	case errors.Is(err, catalog.ErrConflict):
		problem(w, 409, "conflict", err.Error())
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &pg) && pg.Code == "57014", errors.As(err, &network) && network.Timeout():
		problem(w, 504, "timeout", "request timed out")
	case errors.Is(err, catalog.ErrUnavailable), errors.As(err, &network),
		errors.As(err, &pg) && (strings.HasPrefix(pg.Code, "08") || pg.Code == "57P01" || pg.Code == "53300" || pg.Code == "55P03"):
		a.logger.WarnContext(r.Context(), "dependency unavailable", "route", r.Pattern, "error", err)
		problem(w, 503, "unavailable", "service temporarily unavailable")
	default:
		a.logger.ErrorContext(r.Context(), "request failed", "route", r.Pattern, "error", err)
		problem(w, 500, "internal_error", "internal server error")
	}
}

func invalid(reason string) error { return fmt.Errorf("%w: %s", catalog.ErrInvalid, reason) }

func positive(value, name string) (int64, error) {
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil || n < 1 {
		return 0, invalid("invalid " + name)
	}
	return n, nil
}

func decode(w http.ResponseWriter, r *http.Request, target any, required ...string) error {
	body := http.MaxBytesReader(w, r.Body, 64<<10)
	defer body.Close()
	payload, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err = json.Unmarshal(payload, &fields); err != nil || fields == nil {
		return invalid("expected one JSON object")
	}
	for key, value := range fields {
		if bytes.Equal(value, []byte("null")) {
			return invalid("null is not accepted for " + key)
		}
	}
	for _, key := range required {
		if _, ok := fields[key]; !ok {
			return invalid("missing " + key)
		}
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return invalid(err.Error())
	}
	return nil
}

func (a *API) acceptsJSON(w http.ResponseWriter, r *http.Request) bool {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		problem(w, 415, "unsupported_media_type", "expected application/json")
		return false
	}
	return true
}

func (a *API) get(w http.ResponseWriter, r *http.Request) {
	id, err := positive(r.PathValue("id"), "product ID")
	if err != nil {
		a.fail(w, r, err)
		return
	}
	q, err := params(r, "fresh")
	if err != nil {
		a.fail(w, r, err)
		return
	}
	fresh, err := boolean(q, "fresh")
	if err != nil {
		a.fail(w, r, err)
		return
	}
	p, err := a.catalog.Get(r.Context(), id, fresh != nil && *fresh)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	respond(w, 200, p)
}

func (a *API) categories(w http.ResponseWriter, r *http.Request) {
	items, err := a.catalog.Categories(r.Context())
	if err != nil {
		a.fail(w, r, err)
		return
	}
	respond(w, 200, map[string]any{"items": items})
}

func (a *API) create(w http.ResponseWriter, r *http.Request) {
	if !a.acceptsJSON(w, r) {
		return
	}
	var f catalog.Fields
	if err := decode(w, r, &f, "sku", "title", "price", "category_id", "brand_id", "in_stock"); err != nil {
		a.fail(w, r, err)
		return
	}
	p, err := a.catalog.Create(r.Context(), f)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	w.Header().Set("Location", "/v1/products/"+strconv.FormatInt(p.ID, 10))
	respond(w, 201, p)
}

func (a *API) update(w http.ResponseWriter, r *http.Request) {
	if !a.acceptsJSON(w, r) {
		return
	}
	id, err := positive(r.PathValue("id"), "product ID")
	if err != nil {
		a.fail(w, r, err)
		return
	}
	var patch catalog.Patch
	if err := decode(w, r, &patch, "version"); err != nil {
		a.fail(w, r, err)
		return
	}
	p, err := a.catalog.Update(r.Context(), id, patch)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	respond(w, 200, p)
}

func (a *API) list(w http.ResponseWriter, r *http.Request) {
	id, err := positive(r.PathValue("id"), "category ID")
	if err != nil {
		a.fail(w, r, err)
		return
	}
	q, err := params(r, "brand_id", "min_price", "max_price", "in_stock", "sort", "limit", "cursor")
	if err != nil {
		a.fail(w, r, err)
		return
	}
	f, err := filter(q)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	f.CategoryID = id
	order := f
	order.Limit = 0
	scope, _ := json.Marshal(order)
	var after *catalog.Position
	if raw := q.Get("cursor"); raw != "" {
		var p catalog.Position
		if err := decodeCursor(raw, scope, &p); err != nil || p.ID < 1 || p.Price < 0 {
			a.fail(w, r, invalid("invalid cursor"))
			return
		}
		after = &p
	}
	items, err := a.catalog.List(r.Context(), f, after)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	page := catalog.Page{Items: items}
	if page.Items == nil {
		page.Items = []catalog.Product{}
	}
	if len(items) > f.Limit {
		page.Items = items[:f.Limit]
		last := page.Items[len(page.Items)-1]
		page.NextCursor = encodeCursor(scope, catalog.Position{Price: last.Price, ID: last.ID})
	}
	respond(w, 200, page)
}

func (a *API) search(w http.ResponseWriter, r *http.Request) {
	q, err := params(r, "brand_id", "min_price", "max_price", "in_stock", "sort", "limit", "cursor", "q", "category_id", "attr.*")
	if err != nil {
		a.fail(w, r, err)
		return
	}
	f, err := filter(q)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	if q.Has("category_id") {
		f.CategoryID, err = positive(q.Get("category_id"), "category_id")
		if err != nil {
			a.fail(w, r, err)
			return
		}
	}
	text := strings.TrimSpace(q.Get("q"))
	if len(text) > 256 {
		a.fail(w, r, invalid("query is too long"))
		return
	}
	attrs := map[string]string{}
	for key := range q {
		if name, ok := strings.CutPrefix(key, "attr."); ok {
			value := q.Get(key)
			if err := catalog.ValidateAttribute(name, value); err != nil {
				a.fail(w, r, err)
				return
			}
			attrs[name] = value
		}
	}
	if len(attrs) > 16 {
		a.fail(w, r, invalid("too many attribute filters"))
		return
	}
	query := catalog.SearchQuery{Filter: f, Text: text, Attributes: attrs}
	scopeQuery := query
	scopeQuery.Limit = 0
	scope, _ := json.Marshal(scopeQuery)
	if raw := q.Get("cursor"); raw != "" {
		if err := decodeCursor(raw, scope, &query.Cursor); err != nil || query.Cursor == "" {
			a.fail(w, r, invalid("invalid cursor"))
			return
		}
	}
	result, err := a.catalog.Search(r.Context(), query)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	if result.NextCursor != "" {
		result.NextCursor = encodeCursor(scope, result.NextCursor)
	}
	respond(w, 200, result)
}

func params(r *http.Request, keys ...string) (url.Values, error) {
	if len(r.URL.RawQuery) > 12000 {
		return nil, invalid("query string too long")
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, invalid("malformed query string")
	}
	for key, values := range q {
		found := false
		for _, allowed := range keys {
			if key == allowed || allowed == "attr.*" && strings.HasPrefix(key, "attr.") {
				found = true
				break
			}
		}
		if !found || len(values) != 1 || values[0] == "" {
			return nil, invalid("invalid query parameter " + key)
		}
	}
	return q, nil
}

func boolean(q url.Values, key string) (*bool, error) {
	if !q.Has(key) {
		return nil, nil
	}
	switch q.Get(key) {
	case "true":
		b := true
		return &b, nil
	case "false":
		b := false
		return &b, nil
	default:
		return nil, invalid("invalid " + key)
	}
}

func filter(q url.Values) (catalog.Filter, error) {
	f := catalog.Filter{Limit: 20}
	var err error
	if q.Has("limit") {
		n, e := positive(q.Get("limit"), "limit")
		if e != nil || n > 100 {
			return f, invalid("limit must be between 1 and 100")
		}
		f.Limit = int(n)
	}
	if q.Has("brand_id") {
		f.BrandID, err = positive(q.Get("brand_id"), "brand_id")
		if err != nil {
			return f, err
		}
	}
	for _, bound := range []struct {
		key string
		to  **int64
	}{{"min_price", &f.MinPrice}, {"max_price", &f.MaxPrice}} {
		if q.Has(bound.key) {
			value, e := strconv.ParseInt(q.Get(bound.key), 10, 64)
			if e != nil || value < 0 {
				return f, invalid("invalid " + bound.key)
			}
			*bound.to = &value
		}
	}
	if f.MinPrice != nil && f.MaxPrice != nil && *f.MinPrice > *f.MaxPrice {
		return f, invalid("min_price exceeds max_price")
	}
	f.InStock, err = boolean(q, "in_stock")
	if err != nil {
		return f, err
	}
	switch q.Get("sort") {
	case "", "price_asc":
	case "price_desc":
		f.Desc = true
	default:
		return f, invalid("sort must be price_asc or price_desc")
	}
	return f, nil
}

func encodeCursor(scope []byte, position any) string {
	hash := sha256.Sum256(scope)
	payload, _ := json.Marshal(position)
	return base64.RawURLEncoding.EncodeToString(append(hash[:16], payload...))
}

func decodeCursor(raw string, scope []byte, position any) error {
	if len(raw) > 10000 {
		return invalid("invalid cursor")
	}
	hash := sha256.Sum256(scope)
	data, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil || len(data) < 17 || !bytes.Equal(hash[:16], data[:16]) {
		return invalid("invalid cursor")
	}
	return json.Unmarshal(data[16:], position)
}
