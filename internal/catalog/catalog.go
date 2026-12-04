package catalog

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/sync/singleflight"
)

var (
	ErrInvalid     = errors.New("invalid input")
	ErrNotFound    = errors.New("not found")
	ErrConflict    = errors.New("conflict")
	ErrUnavailable = errors.New("dependency unavailable")
)

var attributeKey = regexp.MustCompile("^[a-zA-Z][a-zA-Z0-9_-]{0,47}$")

type Fields struct {
	SKU         string            `json:"sku"`
	Title       string            `json:"title"`
	Description string            `json:"description"`
	Price       int64             `json:"price"`
	CategoryID  int64             `json:"category_id"`
	BrandID     int64             `json:"brand_id"`
	Attributes  map[string]string `json:"attributes"`
	Images      []string          `json:"images"`
	InStock     bool              `json:"in_stock"`
}

type Product struct {
	ID int64 `json:"id"`
	Fields
	Version   int64     `json:"version"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type Patch struct {
	Version     int64              `json:"version"`
	SKU         *string            `json:"sku"`
	Title       *string            `json:"title"`
	Description *string            `json:"description"`
	Price       *int64             `json:"price"`
	CategoryID  *int64             `json:"category_id"`
	BrandID     *int64             `json:"brand_id"`
	Attributes  *map[string]string `json:"attributes"`
	Images      *[]string          `json:"images"`
	InStock     *bool              `json:"in_stock"`
}

type Category struct {
	ID       int64  `json:"id"`
	ParentID *int64 `json:"parent_id"`
	Name     string `json:"name"`
}

type CategoryNode struct {
	Category
	Children []*CategoryNode `json:"children"`
}

type Filter struct {
	CategoryID int64
	BrandID    int64
	MinPrice   *int64
	MaxPrice   *int64
	InStock    *bool
	Desc       bool
	Limit      int
}

type Position struct {
	Price int64 `json:"price"`
	ID    int64 `json:"id"`
}

type SearchQuery struct {
	Filter
	Text       string
	Attributes map[string]string
	Cursor     string
}

type Page struct {
	Items      []Product `json:"items"`
	NextCursor string    `json:"next_cursor,omitempty"`
}

func (f *Fields) Validate() error {
	f.SKU = strings.TrimSpace(f.SKU)
	f.Title = strings.TrimSpace(f.Title)
	if f.SKU == "" || utf8.RuneCountInString(f.SKU) > 64 ||
		f.Title == "" || utf8.RuneCountInString(f.Title) > 240 ||
		utf8.RuneCountInString(f.Description) > 8000 || f.Price < 0 || f.CategoryID < 1 || f.BrandID < 1 ||
		len(f.Images) > 16 || len(f.Attributes) > 32 ||
		strings.ContainsRune(f.SKU, 0) || strings.ContainsRune(f.Title, 0) || strings.ContainsRune(f.Description, 0) {
		return fmt.Errorf("%w: invalid product fields", ErrInvalid)
	}
	for key, value := range f.Attributes {
		if err := ValidateAttribute(key, value); err != nil {
			return err
		}
	}
	for _, image := range f.Images {
		u, err := url.Parse(image)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || len(image) > 2048 {
			return fmt.Errorf("%w: invalid image URL", ErrInvalid)
		}
	}
	if f.Attributes == nil {
		f.Attributes = map[string]string{}
	}
	if f.Images == nil {
		f.Images = []string{}
	}
	return nil
}

func ValidateAttribute(key, value string) error {
	if !attributeKey.MatchString(key) || value == "" || len(value) > 256 || strings.ContainsRune(value, 0) {
		return fmt.Errorf("%w: invalid attribute", ErrInvalid)
	}
	return nil
}

func (p Patch) Merge(f Fields) (Fields, error) {
	if p.Version < 1 {
		return f, fmt.Errorf("%w: version is required", ErrInvalid)
	}
	if p.SKU == nil && p.Title == nil && p.Description == nil && p.Price == nil &&
		p.CategoryID == nil && p.BrandID == nil && p.Attributes == nil && p.Images == nil && p.InStock == nil {
		return f, fmt.Errorf("%w: supply at least one field to update", ErrInvalid)
	}
	assign(&f.SKU, p.SKU)
	assign(&f.Title, p.Title)
	assign(&f.Description, p.Description)
	assign(&f.Price, p.Price)
	assign(&f.CategoryID, p.CategoryID)
	assign(&f.BrandID, p.BrandID)
	assign(&f.Attributes, p.Attributes)
	assign(&f.Images, p.Images)
	assign(&f.InStock, p.InStock)
	return f, f.Validate()
}

func assign[T any](to, from *T) {
	if from != nil {
		*to = *from
	}
}

type Repository interface {
	Get(context.Context, int64, bool) (Product, error)
	Categories(context.Context) ([]Category, error)
	List(context.Context, Filter, *Position) ([]Product, error)
	Create(context.Context, Fields) (Product, error)
	Update(context.Context, int64, int64, Fields) (Product, error)
}

type Cache interface {
	Get(context.Context, int64) (Product, bool)
	Put(context.Context, Product)
	Invalidate(context.Context, Product)
}

type Searcher interface {
	Search(context.Context, SearchQuery) (Page, error)
}

type Service struct {
	repo      Repository
	cache     Cache
	search    Searcher
	cacheLoad CacheLoad
	loads     singleflight.Group
}

type CacheLoad struct {
	Timeout     time.Duration
	OnCoalesced func()
}

func New(repo Repository, cache Cache, search Searcher, load CacheLoad) *Service {
	return &Service{repo: repo, cache: cache, search: search, cacheLoad: load}
}

func (s *Service) Get(ctx context.Context, id int64, fresh bool) (Product, error) {
	if fresh || s.cache == nil {
		return s.repo.Get(ctx, id, fresh)
	}
	if p, ok := s.cache.Get(ctx, id); ok {
		return p, nil
	}
	if err := ctx.Err(); err != nil {
		return Product{}, err
	}

	loaded := false
	result := s.loads.DoChan(strconv.FormatInt(id, 10), func() (any, error) {
		loaded = true
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cacheLoad.Timeout)
		defer cancel()
		// A previous load may have filled the cache since this caller's miss.
		if p, ok := s.cache.Get(loadCtx, id); ok {
			return p, nil
		}
		p, err := s.repo.Get(loadCtx, id, false)
		if err == nil {
			s.cache.Put(loadCtx, p)
		}
		return p, err
	})
	select {
	case <-ctx.Done():
		return Product{}, ctx.Err()
	case res := <-result:
		// The result send synchronizes with the loader's write to loaded.
		if !loaded && s.cacheLoad.OnCoalesced != nil {
			s.cacheLoad.OnCoalesced()
		}
		return res.Val.(Product), res.Err
	}
}

func (s *Service) Categories(ctx context.Context) ([]*CategoryNode, error) {
	categories, err := s.repo.Categories(ctx)
	if err != nil {
		return nil, err
	}
	nodes := make(map[int64]*CategoryNode, len(categories))
	root := []*CategoryNode{}
	for _, category := range categories {
		nodes[category.ID] = &CategoryNode{Category: category, Children: []*CategoryNode{}}
	}
	for _, category := range categories {
		if category.ParentID == nil {
			root = append(root, nodes[category.ID])
		} else if parent := nodes[*category.ParentID]; parent != nil {
			parent.Children = append(parent.Children, nodes[category.ID])
		}
	}
	return root, nil
}

func (s *Service) List(ctx context.Context, f Filter, p *Position) ([]Product, error) {
	return s.repo.List(ctx, f, p)
}

func (s *Service) Create(ctx context.Context, f Fields) (Product, error) {
	if err := f.Validate(); err != nil {
		return Product{}, err
	}
	p, err := s.repo.Create(ctx, f)
	if err == nil && s.cache != nil {
		s.cache.Invalidate(ctx, p)
	}
	return p, err
}

func (s *Service) Update(ctx context.Context, id int64, patch Patch) (Product, error) {
	if patch.Version < 1 {
		return Product{}, fmt.Errorf("%w: version is required", ErrInvalid)
	}
	current, err := s.repo.Get(ctx, id, true)
	if err != nil {
		return Product{}, err
	}
	if patch.Version != current.Version {
		return Product{}, ErrConflict
	}
	fields, err := patch.Merge(current.Fields)
	if err != nil {
		return Product{}, err
	}
	p, err := s.repo.Update(ctx, id, patch.Version, fields)
	if err == nil && s.cache != nil {
		s.cache.Invalidate(ctx, p)
	}
	return p, err
}

func (s *Service) Search(ctx context.Context, q SearchQuery) (Page, error) {
	if s.search == nil {
		return Page{}, ErrUnavailable
	}
	return s.search.Search(ctx, q)
}
