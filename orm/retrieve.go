package orm

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/stubbedev/storm/internal/sqltext"
)

const (
	oneRow          = 1
	soleProbe       = 2
	pluckValueIndex = 0
	pluckKeyIndex   = 1
	minChunkSize    = 1
	chunkWhileSize  = 500
	minPerPage      = 1
	firstPosition   = 1
	ceilingBias     = 1
	lookahead       = 1
	singleTerm      = 1
	restStart       = 1
	noCursor        = ""
	aggregateAlias  = "aggregate"
	countFromOpen   = selectKeyword + countAll + sqltext.From + sqltext.OpenParen
	keywordExplain  = "EXPLAIN "
	docOpPluck      = "pluck"

	reasonPluckExpression     = "plucking an expression rather than a column"
	reasonAggregateExpression = "aggregating an expression rather than a column"
	reasonExplain             = "explain"

	errStopIteration           = "orm: stop iteration"
	errFmtPluck                = "orm: pluck %s from %s: %w"
	errFmtPluckOn              = "orm: pluck on %s: %w"
	errFmtChunkSize            = "orm: chunk size must be at least 1, got %d"
	errFmtPaginate             = "orm: paginate needs perPage and page of at least 1, got %d and %d"
	errCursorNeedsColumnOrders = "orm: CursorPaginate needs column orders"
	errFmtCursorPerPage        = "orm: CursorPaginate needs perPage of at least 1, got %d"
	errFmtEncodingCursor       = "orm: encoding a cursor: %w"
	errFmtBadCursor            = "orm: bad cursor: %w"
	errFmtCursorValueCount     = "orm: bad cursor: %d values for %d order columns"
)

// ErrStop can be returned from a Chunk callback to stop without an error.
var ErrStop = errors.New(errStopIteration)

// Get runs the query and returns all matching models with eager loads applied.
func (q Query[M, K]) Get() ([]M, error) {
	ctx := q.context()
	q = q.prepared()
	if models, err := q.findDocs(ctx); err != nil || models != nil {
		return models, err
	}
	rows, err := q.query(ctx, func(b *SQL) { q.renderSelect(b, nil) })
	if err != nil {
		return nil, err
	}
	models, err := q.scan(rows)
	if err != nil {
		return nil, err
	}
	if err := q.finish(ctx, models); err != nil {
		return nil, err
	}
	return models, nil
}

func (q Query[M, K]) scan(rows *resultRows) ([]M, error) {
	defer closeRows(rows)
	dests, err := newModelDests(q.table, q.dests())
	if err != nil {
		return nil, err
	}
	args := dests.args()
	var models []M
	var zero M
	for rows.Next() {
		models = append(models, zero)
		m := &models[len(models)-lastElement]
		dests.bind(m)
		if err := rows.Scan(args...); err != nil {
			return nil, err
		}
		q.table.sync(m)
	}
	return models, rows.Err()
}

// finish runs eager loads and Retrieved events.
func (q Query[M, K]) finish(ctx context.Context, models []M) error {
	for _, load := range q.eager {
		if err := load(ctx, q.onConn, models); err != nil {
			return err
		}
	}
	for i := range models {
		if err := q.table.fire(ctx, Retrieved, &models[i]); err != nil {
			return err
		}
	}
	return nil
}

// All returns every row (Model::all()).
func (s Session[M, K]) All() ([]M, error) {
	t, ctx := s.t, s.context()
	return t.Query().WithContext(ctx).Get()
}

// First returns the first matching model or ErrNotFound (first / firstOrFail).
func (q Query[M, K]) First() (M, error) {
	ctx := q.context()
	models, err := q.Limit(oneRow).WithContext(ctx).Get()
	if err != nil || len(models) == emptyLen {
		var zero M
		return zero, cmp.Or(err, ErrNotFound)
	}
	return models[firstIndex], nil
}

// FirstOr returns the first match, or the result of fn if there is none.
func (q Query[M, K]) FirstOr(fn func() (M, error)) (M, error) {
	ctx := q.context()
	m, err := q.WithContext(ctx).First()
	if errors.Is(err, ErrNotFound) {
		return fn()
	}
	return m, err
}

// Sole returns the only matching model; ErrNotFound or ErrMultipleRecords otherwise.
func (q Query[M, K]) Sole() (M, error) {
	ctx := q.context()
	return sole(q.Limit(soleProbe).WithContext(ctx).Get())
}

// sole is the one item of items: ErrNotFound for none, ErrMultipleRecords
// for more.
func sole[T any](items []T, err error) (T, error) {
	var zero T
	switch {
	case err != nil:
		return zero, err
	case len(items) == emptyLen:
		return zero, ErrNotFound
	case len(items) > oneRow:
		return zero, ErrMultipleRecords
	}
	return items[firstIndex], nil
}

// Find returns the model with the given primary key (find / findOrFail).
func (q Query[M, K]) Find(id K) (M, error) {
	ctx := q.context()
	return q.WhereKey(id).WithContext(ctx).First()
}

// FindOr returns the model with the given primary key, or the result of fn
// when there is none (findOr).
func (q Query[M, K]) FindOr(id K, fn func() (M, error)) (M, error) {
	ctx := q.context()
	m, err := q.WithContext(ctx).Find(id)
	if errors.Is(err, ErrNotFound) {
		return fn()
	}
	return m, err
}

// FindMany returns the models with the given primary keys.
func (q Query[M, K]) FindMany(ids ...K) ([]M, error) {
	ctx := q.context()
	return q.WhereKey(ids...).WithContext(ctx).Get()
}

func (s Session[M, K]) Find(id K) (M, error) {
	t, ctx := s.t, s.context()
	return t.Query().WithContext(ctx).Find(id)
}

func (s Session[M, K]) FindOr(id K, fn func() (M, error)) (M, error) {
	t, ctx := s.t, s.context()
	return t.Query().WithContext(ctx).FindOr(id, fn)
}

func (s Session[M, K]) FindMany(ids ...K) ([]M, error) {
	t, ctx := s.t, s.context()
	return t.Query().WithContext(ctx).FindMany(ids...)
}

func (t *Table[M, K]) WhereKey(ids ...K) Query[M, K] { return t.Query().WhereKey(ids...) }

func (t *Table[M, K]) WhereKeyNot(ids ...K) Query[M, K] { return t.Query().WhereKeyNot(ids...) }

func (t *Table[M, K]) Where(conds ...Cond[M]) Query[M, K] { return t.Query().Where(conds...) }

// ---------------------------------------------------------------------------
// Aggregates and single values
// ---------------------------------------------------------------------------

func (q Query[M, K]) Exists() (bool, error) {
	ctx := q.context()
	q = q.prepared()
	if n, ok, err := q.countDocs(ctx); ok {
		return err == nil && n > noCount, err
	}
	q.extras, q.eager = nil, nil
	rows, err := q.Limit(oneRow).query(ctx, func(b *SQL) { q.Limit(oneRow).renderSelect(b, selectOne) })
	if err != nil {
		return false, err
	}
	defer closeRows(rows)
	return rows.Next(), rows.Err()
}

func (q Query[M, K]) DoesntExist() (bool, error) {
	ctx := q.context()
	ok, err := q.WithContext(ctx).Exists()
	return !ok, err
}

func (q Query[M, K]) Count() (int64, error) {
	ctx := q.context()
	q = q.prepared()
	if n, ok, err := q.countDocs(ctx); ok {
		return n, err
	}
	if len(q.groups) > emptyLen || q.distinct || len(q.unions) > emptyLen {
		inner := q.forAggregate()
		return scalarOn[int64](ctx, q.connName(), func(b *SQL) {
			b.Write(countFromOpen)
			inner.renderSelect(b, nil)
			b.Write(sqltext.CloseParen, sqltext.As)
			b.Ident(aggregateAlias)
		})
	}
	return selectScalar[int64](ctx, q, Count[M]().build)
}

// Sum only accepts numeric expressions: Sum(Users.Email) does not compile.
func (q Query[M, K]) Sum[V Number](e Expr[M, V]) (V, error) {
	ctx := q.context()
	return aggregate[V](ctx, q, AggregateSum, e)
}

func (q Query[M, K]) Avg[V Number](e Expr[M, V]) (float64, error) {
	ctx := q.context()
	return aggregate[float64](ctx, q, AggregateAvg, e)
}

func (q Query[M, K]) Min[V any](e Expr[M, V]) (V, error) {
	ctx := q.context()
	return aggregate[V](ctx, q, AggregateMin, e)
}

func (q Query[M, K]) Max[V any](e Expr[M, V]) (V, error) {
	ctx := q.context()
	return aggregate[V](ctx, q, AggregateMax, e)
}

// Pluck returns one expression per row; V comes from the expression, so
// Pluck(Users.Email) is a []string.
func (q Query[M, K]) Pluck[V any](e Expr[M, V]) ([]V, error) {
	ctx := q.context()
	q = q.prepared()
	if docs, cols, ok, err := q.pluckDocs(ctx, e); err != nil || ok {
		if err != nil {
			return nil, err
		}
		out := make([]V, len(docs))
		for i, d := range docs {
			if err := (nullable{&out[i]}).Scan(d[cols[firstIndex]]); err != nil {
				return nil, fmt.Errorf(errFmtPluck, cols[firstIndex], q.table.Name, err)
			}
		}
		return out, nil
	}
	rows, err := q.query(ctx, func(b *SQL) { q.renderSelect(b, e.build) })
	if err != nil {
		return nil, err
	}
	defer closeRows(rows)
	var out []V
	for rows.Next() {
		var v V
		if err := rows.Scan(nullable{&v}); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// PluckMap is pluck('value', 'key').
func (q Query[M, K]) PluckMap[G comparable, V any](key Expr[M, G], val Expr[M, V]) (map[G]V, error) {
	ctx := q.context()
	q = q.prepared()
	if docs, cols, ok, err := q.pluckDocs(ctx, val, key); err != nil || ok {
		if err != nil {
			return nil, err
		}
		out := make(map[G]V, len(docs))
		for _, d := range docs {
			var k G
			var v V
			if err := (nullable{&v}).Scan(d[cols[pluckValueIndex]]); err != nil {
				return nil, fmt.Errorf(errFmtPluck, cols[pluckValueIndex], q.table.Name, err)
			}
			if err := (nullable{&k}).Scan(d[cols[pluckKeyIndex]]); err != nil {
				return nil, fmt.Errorf(errFmtPluck, cols[pluckKeyIndex], q.table.Name, err)
			}
			out[k] = v
		}
		return out, nil
	}
	rows, err := q.query(ctx, func(b *SQL) {
		q.renderSelect(b, func(b *SQL) { val.build(b); b.Write(sqltext.ListSeparator); key.build(b) })
	})
	if err != nil {
		return nil, err
	}
	defer closeRows(rows)
	out := map[G]V{}
	for rows.Next() {
		var k G
		var v V
		if err := rows.Scan(nullable{&v}, nullable{&k}); err != nil {
			return nil, err
		}
		out[k] = v
	}
	return out, rows.Err()
}

func (q Query[M, K]) pluckDocs(ctx context.Context, exprs ...AnyExpr) ([]map[string]any, []string, bool, error) {
	ds, ok, err := q.docstore(ctx)
	if err != nil || !ok {
		return nil, nil, false, err
	}
	cols := make([]string, len(exprs))
	for i, e := range exprs {
		f, ok := e.(interface{ docColumn() string })
		if !ok || f.docColumn() == noDocColumn {
			return nil, nil, true, fmt.Errorf(errFmtPluckOn, q.table.Name, &ErrNotTranslatable{Reason: reasonPluckExpression})
		}
		cols[i] = f.docColumn()
	}
	p, err := q.planOf(docOpPluck)
	if err != nil {
		return nil, nil, true, err
	}
	p.Columns = cols
	start := time.Now()
	docs, err := ds.FindDocs(ctx, p)
	emitDoc(q.connName(), docOpPluck, p, time.Since(start), err)
	return docs, cols, true, err
}

// Value returns one expression from the first row.
func (q Query[M, K]) Value[V any](e Expr[M, V]) (V, error) {
	ctx := q.context()
	vs, err := q.Limit(oneRow).WithContext(ctx).Pluck(e)
	if err != nil || len(vs) == emptyLen {
		var zero V
		return zero, cmp.Or(err, ErrNotFound)
	}
	return vs[firstIndex], nil
}

// KeyBy returns the models indexed by a column.
func (q Query[M, K]) KeyBy[G comparable](col Column[M, K, G]) (map[G]M, error) {
	ctx := q.context()
	models, err := q.WithContext(ctx).Get()
	if err != nil {
		return nil, err
	}
	out := make(map[G]M, len(models))
	for i := range models {
		out[col.Get(&models[i])] = models[i]
	}
	return out, nil
}

// Grouped returns the models grouped by a column (collection groupBy; the
// name GroupBy is the SQL clause).
func (q Query[M, K]) Grouped[G comparable](col Column[M, K, G]) (map[G][]M, error) {
	ctx := q.context()
	models, err := q.WithContext(ctx).Get()
	if err != nil {
		return nil, err
	}
	out := map[G][]M{}
	for i := range models {
		k := col.Get(&models[i])
		out[k] = append(out[k], models[i])
	}
	return out, nil
}

// Map runs the query and transforms each model.
func (q Query[M, K]) Map[R any](fn func(M) R) ([]R, error) {
	ctx := q.context()
	models, err := q.WithContext(ctx).Get()
	if err != nil {
		return nil, err
	}
	out := make([]R, len(models))
	for i, m := range models {
		out[i] = fn(m)
	}
	return out, nil
}

func (q Query[M, K]) forAggregate() Query[M, K] {
	q.orders, q.limit, q.offset, q.eager, q.extras = nil, noLimit, noOffset, nil, nil
	return q
}

func aggregate[V, M any, K comparable](ctx context.Context, q Query[M, K], agg Aggregate, e AnyExpr) (V, error) {
	q = q.prepared().forAggregate()
	ds, ok, err := q.docstore(ctx)
	if err != nil {
		var zero V
		return zero, err
	}
	if !ok {
		v, err := optionalOn[V](ctx, q.connName(), func(b *SQL) { q.renderSelect(b, func(b *SQL) { agg.build(b, e) }) })
		if err != nil {
			var zero V
			return zero, err
		}
		return aggregated(agg, v, q.table.Name)
	}
	method := strings.ToLower(agg.String())
	f, ok := e.(interface{ docColumn() string })
	if !ok || f.docColumn() == noDocColumn {
		var zero V
		return zero, fmt.Errorf(errFmtMethodOnTable, method, q.table.Name, &ErrNotTranslatable{Reason: reasonAggregateExpression})
	}
	p, err := q.planOf(method)
	if err != nil {
		var zero V
		return zero, err
	}
	p.Columns = nil
	return aggregateDocs[V](ctx, ds, q.connName(), p, agg, f.docColumn())
}

func selectScalar[V, M any, K comparable](ctx context.Context, q Query[M, K], list frag) (V, error) {
	q = q.forAggregate()
	return scalarOn[V](ctx, q.connName(), func(b *SQL) { q.renderSelect(b, list) })
}

// Explain returns the database's query plan for the query as one map of
// column name to value per row (explain()).
func (q Query[M, K]) Explain() ([]map[string]any, error) {
	ctx := q.context()
	if _, ok, err := q.docstore(ctx); err != nil {
		return nil, err
	} else if ok {
		return nil, &ErrNotTranslatable{Reason: reasonExplain}
	}
	q = q.prepared()
	q.extras, q.eager = nil, nil
	return explainOn(ctx, q.connName(), func(b *SQL) { q.renderSelect(b, nil) })
}

// explainOn returns the engine's plan for the SELECT query renders.
func explainOn(ctx context.Context, conn string, query frag) ([]map[string]any, error) {
	rows, err := readRows(ctx, conn, func(b *SQL) {
		b.Write(keywordExplain)
		query(b)
	})
	if err != nil {
		return nil, err
	}
	defer closeRows(rows)
	return scanMaps(rows)
}

// ---------------------------------------------------------------------------
// Chunking and iteration
// ---------------------------------------------------------------------------

// Chunk processes results in pages of size (ordered queries only).
// Return ErrStop from fn to stop early.
func (q Query[M, K]) Chunk(size int, fn func([]M) error) error {
	ctx := q.context()
	q = q.stableOrder(ctx)
	return chunkPages(size, func(limit, offset int) ([]M, error) { return q.Limit(limit).Offset(offset).WithContext(ctx).Get() }, fn)
}

// stableOrder ends the order with the primary key, so offset pages
// neither skip nor repeat rows that tie on (or lack) the other orders.
// Queries the key cannot order (grouped, distinct, unions, a select
// without the key, vector searches) and document stores keep theirs.
func (q Query[M, K]) stableOrder(ctx context.Context) Query[M, K] {
	t := q.table
	if t.PrimaryKey == noKey || len(q.groups) > emptyLen || q.distinct || len(q.unions) > emptyLen {
		return q
	}
	if q.selects != nil && !slices.Contains(names(q.selects), t.PrimaryKey) {
		return q
	}
	if slices.ContainsFunc(q.orders, func(o Order[M]) bool { return o.vec != nil || o.col != nil && o.col.Name() == t.PrimaryKey }) {
		return q
	}
	if _, doc, err := q.docstore(ctx); err != nil || doc {
		return q
	}
	return q.OrderBy(t.keyOrder())
}

// ChunkByID pages by primary key, safe when fn modifies the rows it gets.
func (q Query[M, K]) ChunkByID(size int, fn func([]M) error) error {
	ctx := q.context()
	return eachChunk(q.chunksByID(ctx, size), fn)
}

// chunkPages hands fn the pages of size rows that page fetches by offset,
// until a short page.
func chunkPages[T any](size int, page func(limit, offset int) ([]T, error), fn func([]T) error) error {
	if size < minChunkSize {
		return fmt.Errorf(errFmtChunkSize, size)
	}
	for offset := noOffset; ; offset += size {
		items, err := page(size, offset)
		if err != nil {
			return err
		}
		if len(items) > emptyLen {
			if err := fn(items); err != nil {
				return ignoreStop(err)
			}
		}
		if len(items) < size {
			return nil
		}
	}
}

func eachChunk[T any](chunks iter.Seq2[[]T, error], fn func([]T) error) error {
	for items, err := range chunks {
		if err != nil {
			return err
		}
		if err := fn(items); err != nil {
			return ignoreStop(err)
		}
	}
	return nil
}

// keysetChunks pages by a key column in ascending order: fetch returns the
// size rows after the given key (nil: from the start), key reads a row's
// key, so rows changed or deleted by the consumer never shift the pages.
func keysetChunks[T any](size int, fetch func(after any) ([]T, error), key func(T) (any, error)) iter.Seq2[[]T, error] {
	return func(yield func([]T, error) bool) {
		if size < minChunkSize {
			yield(nil, fmt.Errorf(errFmtChunkSize, size))
			return
		}
		var after any
		for {
			items, err := fetch(after)
			if err != nil {
				yield(nil, err)
				return
			}
			if len(items) == emptyLen || !yield(items, nil) || len(items) < size {
				return
			}
			if after, err = key(items[len(items)-lastElement]); err != nil {
				yield(nil, err)
				return
			}
		}
	}
}

// flatten streams the items of chunks one at a time.
func flatten[T any](chunks iter.Seq2[[]T, error]) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		for items, err := range chunks {
			if err != nil {
				var zero T
				yield(zero, err)
				return
			}
			for _, it := range items {
				if !yield(it, nil) {
					return
				}
			}
		}
	}
}

// Lazy streams models chunk by chunk (lazyById), with eager loads per chunk:
//
//	for u, err := range Users.Query().With(UserPosts).WithContext(ctx).Lazy(500) { ... }
func (q Query[M, K]) Lazy(size int) iter.Seq2[M, error] {
	ctx := q.context()
	return flatten(q.chunksByID(ctx, size))
}

func (q Query[M, K]) chunksByID(ctx context.Context, size int) iter.Seq2[[]M, error] {
	page := q.Reorder(q.table.keyOrder()).Limit(size)
	return keysetChunks(size, func(after any) ([]M, error) {
		if after == nil {
			return page.WithContext(ctx).Get()
		}
		return page.Where(q.table.column(q.table.PrimaryKey).Gt(after)).WithContext(ctx).Get()
	}, func(m M) (any, error) { return q.table.key(&m), nil })
}

// ChunkWhile processes results ordered by primary key, splitting into a
// new chunk whenever compare is false for two consecutive rows
// (chunkWhile). Return ErrStop from fn to stop early.
func (q Query[M, K]) ChunkWhile(compare func(prev, cur M) bool, fn func([]M) error) error {
	ctx := q.context()
	var batch []M
	flush := func() error {
		if len(batch) > emptyLen {
			if err := fn(batch); err != nil {
				return ignoreStop(err)
			}
			batch = nil
		}
		return nil
	}
	for models, err := range q.chunksByID(ctx, chunkWhileSize) {
		if err != nil {
			return err
		}
		for _, m := range models {
			if len(batch) > emptyLen && !compare(batch[len(batch)-lastElement], m) {
				if err := flush(); err != nil {
					return err
				}
			}
			batch = append(batch, m)
		}
	}
	return flush()
}

// Cursor streams rows one at a time over a single query, without eager
// loading (cursor()).
func (q Query[M, K]) Cursor() iter.Seq2[M, error] {
	ctx := q.context()
	return func(yield func(M, error) bool) {
		var zero M
		q := q.prepared()
		rows, err := q.query(ctx, func(b *SQL) { q.renderSelect(b, nil) })
		if err != nil {
			yield(zero, err)
			return
		}
		defer closeRows(rows)
		dests, err := newModelDests(q.table, q.dests())
		if err != nil {
			yield(zero, err)
			return
		}
		args := dests.args()
		for rows.Next() {
			var m M
			dests.bind(&m)
			if err := rows.Scan(args...); err != nil {
				yield(zero, err)
				return
			}
			q.table.sync(&m)
			if err := q.table.fire(ctx, Retrieved, &m); err != nil {
				yield(zero, err)
				return
			}
			if !yield(m, nil) {
				return
			}
		}
		if err := rows.Err(); err != nil {
			yield(zero, err)
		}
	}
}

func ignoreStop(err error) error {
	if errors.Is(err, ErrStop) {
		return nil
	}
	return err
}

// ---------------------------------------------------------------------------
// Pagination
// ---------------------------------------------------------------------------

// Page is a length-aware page (paginate()), shaped like Laravel's JSON.
// From and To are the 1-based positions of the first and last item in the
// whole result, both 0 on an empty page.
type Page[M any] struct {
	Items       []M   `json:"data"`
	Total       int64 `json:"total"`
	PerPage     int   `json:"per_page"`
	CurrentPage int   `json:"current_page"`
	LastPage    int   `json:"last_page"`
	From        int64 `json:"from"`
	To          int64 `json:"to"`
	HasMore     bool  `json:"has_more"`
}

// SimplePage is a page without a total count (simplePaginate()).
type SimplePage[M any] struct {
	Items       []M  `json:"data"`
	PerPage     int  `json:"per_page"`
	CurrentPage int  `json:"current_page"`
	HasMore     bool `json:"has_more"`
}

// CursorPage is a keyset page (cursorPaginate()): NextCursor fetches the
// items after it and PrevCursor the items before it, each empty when there
// are none.
type CursorPage[M any] struct {
	Items      []M    `json:"data"`
	PerPage    int    `json:"per_page"`
	NextCursor string `json:"next_cursor,omitempty"`
	PrevCursor string `json:"prev_cursor,omitempty"`
}

// Paginate returns page (from 1) of perPage models with the total count;
// it works on every engine, document stores included.
func (q Query[M, K]) Paginate(perPage, page int) (Page[M], error) {
	ctx := q.context()
	q = q.stableOrder(ctx)
	return paginate(perPage, page, func() (int64, error) { return q.WithContext(ctx).Count() },
		func(limit, offset int) ([]M, error) { return q.Limit(limit).Offset(offset).WithContext(ctx).Get() })
}

// SimplePaginate is Paginate without the count query: it only reports
// whether another page follows.
func (q Query[M, K]) SimplePaginate(perPage, page int) (SimplePage[M], error) {
	ctx := q.context()
	q = q.stableOrder(ctx)
	return simplePaginate(perPage, page, func(limit, offset int) ([]M, error) { return q.Limit(limit).Offset(offset).WithContext(ctx).Get() })
}

func checkPage(perPage, page int) error {
	if perPage < minPerPage || page < firstPage {
		return fmt.Errorf(errFmtPaginate, perPage, page)
	}
	return nil
}

func paginate[T any](perPage, page int, count func() (int64, error), get func(limit, offset int) ([]T, error)) (Page[T], error) {
	if err := checkPage(perPage, page); err != nil {
		return Page[T]{}, err
	}
	total, err := count()
	if err != nil {
		return Page[T]{}, err
	}
	offset := (page - firstPage) * perPage
	items, err := get(perPage, offset)
	if err != nil {
		return Page[T]{}, err
	}
	last := max(firstPage, int((total+int64(perPage)-ceilingBias)/int64(perPage)))
	p := Page[T]{Items: items, Total: total, PerPage: perPage, CurrentPage: page, LastPage: last, HasMore: page < last}
	if len(items) > emptyLen {
		p.From = int64(offset) + firstPosition
		p.To = int64(offset + len(items))
	}
	return p, nil
}

func simplePaginate[T any](perPage, page int, get func(limit, offset int) ([]T, error)) (SimplePage[T], error) {
	if err := checkPage(perPage, page); err != nil {
		return SimplePage[T]{}, err
	}
	items, err := get(perPage+lookahead, (page-firstPage)*perPage)
	if err != nil {
		return SimplePage[T]{}, err
	}
	more := len(items) > perPage
	if more {
		items = items[:perPage]
	}
	return SimplePage[T]{Items: items, PerPage: perPage, CurrentPage: page, HasMore: more}, nil
}

// CursorPaginate pages by the values of the ORDER BY columns (keyset
// pagination), from the start or from a page's NextCursor or PrevCursor.
// Orders must be plain columns; with none, the primary key is used.
func (q Query[M, K]) CursorPaginate(perPage int, cursor string) (CursorPage[M], error) {
	ctx := q.context()
	orders := q.orders
	if len(orders) == emptyLen {
		orders = []Order[M]{q.table.keyOrder()}
	}
	terms := make([]keysetTerm, len(orders))
	for i, o := range orders {
		if o.col == nil {
			return CursorPage[M]{}, errors.New(errCursorNeedsColumnOrders)
		}
		terms[i] = keysetTerm{e: o.col, col: o.col.Name(), desc: o.desc, pos: i}
		if nullableColumn(o.col) || slices.Contains(q.table.NullZero, o.col.Name()) {
			terms[i].nulls = NullsLast
		}
	}
	value := func(m M, i int) any {
		v := orders[i].col.anyValue(&m)
		if terms[i].nulls != NullsDefault && isZero(v) && slices.Contains(q.table.NullZero, terms[i].col) {
			return nil
		}
		return v
	}
	return cursorPaginate(perPage, cursor, terms,
		func(i int, raw json.RawMessage) (any, error) { return orders[i].col.decode(raw) },
		func(terms []keysetTerm, after *Cond[M], limit int) ([]M, error) {
			ordered := make([]Order[M], len(terms))
			for i, t := range terms {
				ordered[i] = t.order(orders[t.pos])
			}
			page := q.Reorder(ordered...).Limit(limit)
			if after != nil {
				page = page.Where(*after)
			}
			return page.WithContext(ctx).Get()
		},
		value)
}

// keysetTerm is one ORDER BY column of a keyset (cursor) page; a nullable
// one sorts its NULLs at one end and pages over them.
type keysetTerm struct {
	e     AnyExpr
	col   string
	desc  bool
	nulls Nulls
	pos   int
}

// write renders the term as an ORDER BY item.
func (t keysetTerm) write(b *SQL) {
	if t.nulls != NullsDefault {
		b.Dialect.OrderNulls(b, t.e, t.desc, t.nulls)
		return
	}
	orderPlain(b, t.e, t.desc)
}

// reversed is t read backwards: the other direction, NULLs at the other end.
func (t keysetTerm) reversed() keysetTerm {
	t.desc = !t.desc
	t.nulls = map[Nulls]Nulls{NullsDefault: NullsDefault, NullsFirst: NullsLast, NullsLast: NullsFirst}[t.nulls]
	return t
}

// order is t as a model order on o's column.
func (t keysetTerm) order[M any](o Order[M]) Order[M] {
	o.f, o.desc, o.nulls = t.write, t.desc, t.nulls
	return o
}

// nullableColumn reports whether c's field can hold NULL (a pointer); a
// nullzero column stores its zero as NULL too.
func nullableColumn[M any](c AnyColumn[M]) bool {
	return reflect.TypeOf(c.anyPtr(new(M))).Elem().Kind() == reflect.Pointer
}

// cursor is what a cursor encodes: the order values of the item it points
// at, and whether it points at the items before that item.
type cursor struct {
	Prev   bool              `json:"prev,omitempty"`
	Values []json.RawMessage `json:"values"`
}

// cursorPaginate fetches perPage items after (or, for a previous-page
// cursor, before) cursor in the order of terms: decode reads term i's value
// back from the cursor, fetch runs the page query in the given order
// (after is nil on the first page), value reads term i from an item.
func cursorPaginate[T, M any](perPage int, encoded string, terms []keysetTerm,
	decode func(i int, raw json.RawMessage) (any, error),
	fetch func(terms []keysetTerm, after *Cond[M], limit int) ([]T, error),
	value func(item T, i int) any,
) (CursorPage[T], error) {
	if perPage < minPerPage {
		return CursorPage[T]{}, fmt.Errorf(errFmtCursorPerPage, perPage)
	}
	order, vals, prev := terms, []any(nil), false
	var err error
	if encoded != noCursor {
		if vals, prev, err = decodeCursor(encoded, len(terms), decode); err != nil {
			return CursorPage[T]{}, err
		}
		if prev {
			order = make([]keysetTerm, len(terms))
			for i, t := range terms {
				order[i] = t.reversed()
			}
		}
	}
	var items []T
	for _, seg := range keysetSegments[M](order, vals) {
		var got []T
		got, err = fetch(seg.order, seg.after, perPage+lookahead-len(items))
		if err != nil {
			return CursorPage[T]{}, err
		}
		if items = append(items, got...); len(items) > perPage {
			break
		}
	}
	more := len(items) > perPage
	if more {
		items = items[:perPage]
	}
	if prev {
		slices.Reverse(items)
	}
	page := CursorPage[T]{Items: items, PerPage: perPage}
	if len(items) == emptyLen {
		return page, nil
	}
	encode := func(item T, back bool) (string, error) {
		c := cursor{Prev: back, Values: make([]json.RawMessage, len(terms))}
		for i := range terms {
			raw, err := json.Marshal(value(item, i))
			if err != nil {
				return noCursor, fmt.Errorf(errFmtEncodingCursor, err)
			}
			c.Values[i] = raw
		}
		raw, err := json.Marshal(c)
		if err != nil {
			return noCursor, fmt.Errorf(errFmtEncodingCursor, err)
		}
		return base64.RawURLEncoding.EncodeToString(raw), nil
	}
	if prev || more {
		if page.NextCursor, err = encode(items[len(items)-lastElement], false); err != nil {
			return CursorPage[T]{}, err
		}
	}
	if prev && more || !prev && encoded != noCursor {
		if page.PrevCursor, err = encode(items[firstIndex], true); err != nil {
			return CursorPage[T]{}, err
		}
	}
	return page, nil
}

func decodeCursor(encoded string, n int, decode func(i int, raw json.RawMessage) (any, error)) ([]any, bool, error) {
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return nil, false, fmt.Errorf(errFmtBadCursor, err)
	}
	var c cursor
	if err := json.Unmarshal(raw, &c); err != nil {
		return nil, false, fmt.Errorf(errFmtBadCursor, err)
	}
	if len(c.Values) != n {
		return nil, false, fmt.Errorf(errFmtCursorValueCount, len(c.Values), n)
	}
	vals := make([]any, n)
	for i, p := range c.Values {
		if string(p) == jsonNull {
			continue
		}
		if vals[i], err = decode(i, p); err != nil {
			return nil, false, fmt.Errorf(errFmtBadCursor, err)
		}
	}
	return vals, c.Prev, nil
}

type keysetSegment[M any] struct {
	after *Cond[M]
	order []keysetTerm
}

func keysetSegments[M any](terms []keysetTerm, vals []any) []keysetSegment[M] {
	t := terms[firstIndex]
	if t.nulls == NullsDefault || len(terms) == singleTerm {
		if vals == nil {
			return []keysetSegment[M]{{order: terms}}
		}
		after := keysetAfter[M](terms, vals)
		return []keysetSegment[M]{{after: &after, order: terms}}
	}
	plain := t
	plain.nulls = NullsDefault
	valued := slices.Concat([]keysetTerm{plain}, terms[restStart:])
	notNull := keysetNull[M](t, true)
	nulls := func(restVals []any) []keysetSegment[M] {
		segs := keysetSegments[M](terms[restStart:], restVals)
		for i, seg := range segs {
			after := keysetNull[M](t, false)
			if seg.after != nil {
				after = And(after, *seg.after)
			}
			segs[i] = keysetSegment[M]{after: &after, order: seg.order}
		}
		return segs
	}
	switch {
	case vals == nil && t.nulls == NullsLast:
		return append([]keysetSegment[M]{{after: &notNull, order: valued}}, nulls(nil)...)
	case vals == nil:
		return append(nulls(nil), keysetSegment[M]{after: &notNull, order: valued})
	case vals[firstIndex] != nil:
		after := keysetAfter[M](valued, vals)
		values := keysetSegment[M]{after: &after, order: valued}
		if t.nulls == NullsLast {
			return append([]keysetSegment[M]{values}, nulls(nil)...)
		}
		return []keysetSegment[M]{values}
	case t.nulls == NullsLast:
		return nulls(vals[restStart:])
	}
	return append(nulls(vals[restStart:]), keysetSegment[M]{after: &notNull, order: valued})
}

func keysetAfter[M any](terms []keysetTerm, vals []any) Cond[M] {
	t, v := terms[firstIndex], vals[firstIndex]
	if len(terms) == singleTerm {
		return keysetPast[M](t, v, false)
	}
	rest := keysetAfter[M](terms[restStart:], vals[restStart:])
	switch {
	case v != nil:
		return And(keysetPast[M](t, v, true), Or(keysetPast[M](t, v, false), rest))
	case t.nulls == NullsLast:
		return And(keysetNull[M](t, false), rest)
	}
	return Or(And(keysetNull[M](t, false), rest), keysetNull[M](t, true))
}

func keysetPast[M any](t keysetTerm, v any, orEqual bool) Cond[M] {
	if v == nil {
		if t.nulls == NullsLast {
			return Or[M]()
		}
		return keysetNull[M](t, true)
	}
	op := string(map[bool]map[bool]Op{false: {false: Gt, true: Gte}, true: {false: Lt, true: Lte}}[t.desc][orEqual])
	c := Cond[M]{
		f:  func(b *SQL) { t.e.build(b); b.Write(sqltext.Space, op, sqltext.Space); b.Arg(v) },
		ir: Field{Column: t.col, Op: op, Value: v},
	}
	if t.nulls == NullsLast {
		return Or(c, keysetNull[M](t, false))
	}
	return c
}

func keysetNull[M any](t keysetTerm, not bool) Cond[M] {
	return Cond[M]{
		f:  func(b *SQL) { t.e.build(b); b.Write(map[bool]string{false: isNull, true: isNotNull}[not]) },
		ir: NullTest{Column: t.col, Not: not},
	}
}

func decodeInto(raw json.RawMessage, ptr any) (any, error) {
	v := reflect.New(reflect.TypeOf(ptr).Elem())
	if err := json.Unmarshal(raw, v.Interface()); err != nil {
		return nil, err
	}
	return v.Elem().Interface(), nil
}
