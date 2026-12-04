package search

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"product-catalog/internal/catalog"
	"product-catalog/internal/resilience"
)

type Elastic struct {
	base, index string
	client      *http.Client
	breaker     *resilience.Breaker
}

var indexPattern = regexp.MustCompile("^[a-z0-9][a-z0-9_-]{0,127}$")

func Open(raw, index string, breaker *resilience.Breaker) (*Elastic, error) {
	uri, err := url.Parse(raw)
	if err != nil || (uri.Scheme != "http" && uri.Scheme != "https") || uri.Host == "" || uri.RawQuery != "" || uri.Fragment != "" || !indexPattern.MatchString(index) {
		return nil, fmt.Errorf("invalid Elasticsearch URL or index")
	}
	return &Elastic{
		base: strings.TrimRight(raw, "/"), index: index,
		client:  &http.Client{Timeout: 2 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		breaker: breaker,
	}, nil
}

func (e *Elastic) call(ctx context.Context, method, path string, body []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, e.base+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := e.client.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("%w: Elasticsearch: %w", catalog.ErrUnavailable, err)
	}
	defer res.Body.Close()
	const maxResponse = 16 << 20
	data, err := io.ReadAll(io.LimitReader(res.Body, maxResponse+1))
	if err != nil {
		return res.StatusCode, nil, fmt.Errorf("%w: Elasticsearch response: %w", catalog.ErrUnavailable, err)
	}
	if len(data) > maxResponse {
		return res.StatusCode, nil, fmt.Errorf("%w: Elasticsearch response too large", catalog.ErrUnavailable)
	}
	return res.StatusCode, data, nil
}

const mapping = `{"mappings":{"dynamic":false,"properties":{
	"id":{"type":"long"},"price":{"type":"long"},"category_id":{"type":"long"},
	"brand_id":{"type":"long"},"in_stock":{"type":"boolean"},"title":{"type":"text"},
	"description":{"type":"text"},"sku":{"type":"keyword"},"attributes":{"type":"flattened"}
}}}`

func isError(data []byte, kind string) bool {
	var envelope struct{ Error struct{ Type string } }
	return json.Unmarshal(data, &envelope) == nil && envelope.Error.Type == kind
}

func (e *Elastic) Ensure(ctx context.Context) error {
	status, data, err := e.call(ctx, http.MethodPut, "/"+e.index, []byte(mapping))
	if err != nil {
		return err
	}
	if status == 200 || status == 201 || status == 400 && isError(data, "resource_already_exists_exception") {
		return nil
	}
	return fmt.Errorf("create Elasticsearch index: HTTP %d: %.300s", status, data)
}

func (e *Elastic) Ready(ctx context.Context) error {
	status, _, err := e.call(ctx, http.MethodHead, "/"+e.index, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("Elasticsearch index readiness: HTTP %d", status)
	}
	return nil
}

var ErrInvalidSnapshot = errors.New("Elasticsearch rejected the product snapshot")

func (e *Elastic) Index(ctx context.Context, id, version int64, payload json.RawMessage) error {
	_, err := e.IndexSnapshot(ctx, id, version, payload)
	return err
}

func (e *Elastic) IndexSnapshot(ctx context.Context, id, version int64, payload json.RawMessage) (versionConflict bool, err error) {
	path := "/" + e.index + "/_doc/" + strconv.FormatInt(id, 10) + "?version_type=external&version=" + strconv.FormatInt(version, 10)
	status, data, err := e.call(ctx, http.MethodPut, path, payload)
	if err != nil {
		return false, err
	}
	if status == http.StatusConflict && isError(data, "version_conflict_engine_exception") {
		return true, nil
	}
	switch status {
	case http.StatusOK, http.StatusCreated:
		return false, nil
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity:
		return false, fmt.Errorf("%w: HTTP %d: %.300s", ErrInvalidSnapshot, status, data)
	default:
		return false, fmt.Errorf("index product: HTTP %d: %.300s", status, data)
	}
}

type position struct {
	PIT  string  `json:"pit"`
	Sort []int64 `json:"sort"`
}

type searchResponse struct {
	PIT      string `json:"pit_id"`
	TimedOut bool   `json:"timed_out"`
	Hits     struct {
		Items []struct {
			Product catalog.Product `json:"_source"`
			Sort    []int64         `json:"sort"`
		} `json:"hits"`
	} `json:"hits"`
}

func (e *Elastic) Search(ctx context.Context, q catalog.SearchQuery) (catalog.Page, error) {
	if e.breaker == nil {
		return e.search(ctx, q)
	}
	if err := ctx.Err(); err != nil {
		return catalog.Page{}, err
	}
	complete, ok := e.breaker.Allow()
	if !ok {
		return catalog.Page{}, fmt.Errorf("%w: Elasticsearch circuit breaker open", catalog.ErrUnavailable)
	}
	page, err := e.search(ctx, q)
	switch {
	case err == nil:
		complete(resilience.Success)
	case ctx.Err() != nil || !errors.Is(err, catalog.ErrUnavailable):
		complete(resilience.Ignore)
	default:
		complete(resilience.Failure)
	}
	return page, err
}

func (e *Elastic) search(ctx context.Context, q catalog.SearchQuery) (catalog.Page, error) {
	const keepAlive = "45s"
	var cursor position
	if q.Cursor != "" {
		if json.Unmarshal([]byte(q.Cursor), &cursor) != nil || cursor.PIT == "" || len(cursor.PIT) > 6000 || len(cursor.Sort) != 3 || cursor.Sort[0] < 0 || cursor.Sort[1] < 1 {
			return catalog.Page{}, fmt.Errorf("%w: malformed search cursor", catalog.ErrInvalid)
		}
	} else {
		status, data, err := e.call(ctx, http.MethodPost, "/"+e.index+"/_pit?keep_alive="+keepAlive, nil)
		if err != nil {
			return catalog.Page{}, err
		}
		var pit struct{ ID string }
		if status != 200 || json.Unmarshal(data, &pit) != nil || pit.ID == "" {
			return catalog.Page{}, fmt.Errorf("%w: open Elasticsearch point in time: HTTP %d", catalog.ErrUnavailable, status)
		}
		cursor.PIT = pit.ID
	}
	filters := []any{}
	term := func(field string, value any) {
		filters = append(filters, map[string]any{"term": map[string]any{field: value}})
	}
	if q.CategoryID > 0 {
		term("category_id", q.CategoryID)
	}
	if q.BrandID > 0 {
		term("brand_id", q.BrandID)
	}
	if q.InStock != nil {
		term("in_stock", *q.InStock)
	}
	rng := map[string]int64{}
	if q.MinPrice != nil {
		rng["gte"] = *q.MinPrice
	}
	if q.MaxPrice != nil {
		rng["lte"] = *q.MaxPrice
	}
	if len(rng) > 0 {
		filters = append(filters, map[string]any{"range": map[string]any{"price": rng}})
	}
	for _, key := range slices.Sorted(maps.Keys(q.Attributes)) {
		term("attributes."+key, q.Attributes[key])
	}
	boolean := map[string]any{"filter": filters}
	if q.Text != "" {
		boolean["must"] = map[string]any{"multi_match": map[string]any{"query": q.Text, "fields": []string{"title", "description", "sku"}, "operator": "and"}}
	}
	dir := "asc"
	if q.Desc {
		dir = "desc"
	}
	request := map[string]any{
		"query": map[string]any{"bool": boolean}, "size": q.Limit + 1, "track_total_hits": false,
		"pit":  map[string]string{"id": cursor.PIT, "keep_alive": keepAlive},
		"sort": []map[string]string{{"price": dir}, {"id": dir}, {"_shard_doc": "asc"}},
	}
	if len(cursor.Sort) > 0 {
		request["search_after"] = cursor.Sort
	}
	body, err := json.Marshal(request)
	if err != nil {
		return catalog.Page{}, err
	}
	status, data, err := e.call(ctx, http.MethodPost, "/_search?allow_partial_search_results=false", body)
	if err != nil {
		return catalog.Page{}, err
	}
	if status == 404 && q.Cursor != "" {
		return catalog.Page{}, fmt.Errorf("%w: search cursor expired", catalog.ErrInvalid)
	}
	var result searchResponse
	if status != 200 || json.Unmarshal(data, &result) != nil || result.TimedOut {
		return catalog.Page{}, fmt.Errorf("%w: query Elasticsearch: HTTP %d", catalog.ErrUnavailable, status)
	}
	if result.PIT != "" {
		cursor.PIT = result.PIT
	}
	items := result.Hits.Items
	page := catalog.Page{Items: make([]catalog.Product, 0, min(len(items), q.Limit))}
	for _, hit := range items[:min(len(items), q.Limit)] {
		page.Items = append(page.Items, hit.Product)
	}
	if len(items) > q.Limit {
		cursor.Sort = items[q.Limit-1].Sort
		next, _ := json.Marshal(cursor)
		page.NextCursor = string(next)
	} else {
		closeBody, _ := json.Marshal(map[string]string{"id": cursor.PIT})
		closeCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		_, _, _ = e.call(closeCtx, http.MethodDelete, "/_pit", closeBody)
	}
	return page, nil
}
