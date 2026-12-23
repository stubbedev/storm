package orm

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/stubbedev/storm/internal/sqltext"
)

const (
	keywordBetween    = " BETWEEN "
	keywordNotBetween = " NOT BETWEEN "
	keywordNotIn      = " NOT IN ("
	notExistsOpen     = "NOT EXISTS ("
	initialLen        = 1

	methodInsertOrIgnore = "insertOrIgnore"
	methodUpsert         = "upsert"

	reasonRowRawCondition = "a raw or SQL-specific condition (whereRaw)"
	reasonRawSource       = "a raw table source (FromRaw)"
	reasonRandomOrder     = "random order"
	reasonComputedSelects = "raw or computed selects"
	reasonColumnAliases   = "column aliases"

	errFmtRawSourceReadOnly = "orm: %s on %s: a raw table source (FromRaw) is read-only"
	errFmtCursorRandomOrder = "orm: cursor pagination on %s needs column orders, not a random order"
	errFmtCursorObject      = "a cursor value cannot be an object: %s"
	errFmtChunkKey          = "orm: chunk %s by %s: the rows must include %s"
	errFmtGroupedAggregate  = "orm: %s on %s: a grouped query has one value per group; select it with SelectCols(orm.%s(...).As(name)) and Get"
	errFmtUnionAggregate    = "orm: %s on %s: aggregate the union in SQL (SelectRaw over a subquery) or Get its rows"
)

const (
	noDocColumn = ""
	jsonNull    = "null"

	clickhouseMultiIf = "multiIf("
	lastElement       = 1
)

// RowQuery is a query on a table without a model — Eloquent's
// DB::table('users'). Rows come back as maps; values are bound as
// arguments and never interpolated. Model-level features (events, casts,
// relations) do not apply.
//
//	rows, err := orm.From("users").
//		Where("active", orm.Eq, true).
//		WhereIn("country_id", 1, 2).
//		WhereNull("deleted_at").
//		OrderBy("name").
//		Get() // []map[string]any{{"id": int64(1), "name": "Alice"}, ...}
//
// Like Query, every method returns a new RowQuery, so builders can be shared.
type RowQuery struct {
	bound
	conn     string
	name     string
	source   frag   // a raw table source (FromRaw), rendered instead of name
	key      string // auto-increment key column for InsertGetID; default "id"
	distinct bool
	selects  []selectTerm
	joins    []frag
	where    []frag
	groups   []frag
	having   []frag
	nodes    []Node // document-store form of where, when translatable
	badNode  bool   // set by clauses with no document form (WhereRaw)
	orders   []keysetTerm
	unions   []rowUnion
	lock     rowLock
	limit    int
	offset   int
	err      error // the first invalid builder call, reported when the query runs
}

type rowUnion struct {
	all bool
	q   RowQuery
}

// From starts a row query on a table by name.
func From(name string) RowQuery { return RowQuery{name: name, key: DefaultKey} }

// FromRaw starts a read-only row query on a raw table source, binding
// args to its ? placeholders — a table function such as DuckDB's
// orm.FromRaw("read_csv(?)", "events.csv").
func FromRaw(source string, args ...any) RowQuery {
	return RowQuery{name: source, key: DefaultKey, source: func(b *SQL) { b.Raw(source, args...) }}
}

// writable refuses writes through a raw table source.
func (r RowQuery) writable(method string) error {
	if r.source != nil {
		return fmt.Errorf(errFmtRawSourceReadOnly, method, r.name)
	}
	return nil
}

// FromTable starts a row query on a model's table and connection, with its
// primary key as the InsertGetID column: orm.FromTable(Users).
func FromTable[M any](ref TableRef[M]) RowQuery {
	t := ref.tableRef()
	return RowQuery{name: t.Name, conn: t.Connection, key: cmp.Or(t.PrimaryKey, DefaultKey)}
}

// WithContext runs the query with ctx (see Query.WithContext).
func (r RowQuery) WithContext(ctx context.Context) RowQuery {
	r.bound = boundTo(ctx)
	return r
}

// On targets a named connection (DB::table(...)->on('analytics')).
func (r RowQuery) On(conn string) RowQuery { r.conn = conn; return r }

// WithKey names the auto-increment column InsertGetID returns (Postgres
// needs it for RETURNING; on SQLite "rowid" works for keyless tables). On a
// document store it is the key InsertOrIgnore matches on.
func (r RowQuery) WithKey(col string) RowQuery { r.key = col; return r }

func (r RowQuery) connName() string { return cmp.Or(r.conn, DefaultConnection) }

func (r RowQuery) cond(col string, op Op, v any) (frag, Node) {
	return func(b *SQL) { compare(b, identExpr(col), op, v) }, Field{Column: col, Op: string(op), Value: v}
}

// Where adds a simple column condition (where('active', '=', true)); the
// operator is an orm.Op constant — Where("active", orm.Eq, true) — or a
// string literal.
func (r RowQuery) Where(col string, op Op, v any) RowQuery {
	return r.addWhere(r.cond(col, op, v))
}

// OrWhere ORs the condition with everything so far.
func (r RowQuery) OrWhere(col string, op Op, v any) RowQuery {
	return r.orWhere(r.cond(col, op, v))
}

// WhereCond adds typed conditions built from any model's columns, with
// values compile-checked against the column type:
// orm.From("users").WhereCond(Users.Karma.Gt(10), Users.Active.Eq(true)).
// Mixing models in one call needs the same model; chain calls to mix.
func (r RowQuery) WhereCond[M any](cs ...Cond[M]) RowQuery {
	for _, c := range cs {
		r = r.addWhere(c.f, c.ir)
	}
	return r
}

// OrWhereCond ORs typed conditions (ANDed together) with everything so
// far: WhereCond(Users.Active.Eq(true)).OrWhereCond(Users.Karma.Gt(90)).
func (r RowQuery) OrWhereCond[M any](cs ...Cond[M]) RowQuery {
	c := And(cs...)
	return r.orWhere(c.f, c.ir)
}

// WhereIn is whereIn on a raw column; the Or forms of every Where OR the
// condition with everything so far.
func (r RowQuery) WhereIn(col string, vs ...any) RowQuery { return r.addWhere(inCond(false, col, vs)) }

func (r RowQuery) WhereNotIn(col string, vs ...any) RowQuery {
	return r.addWhere(inCond(true, col, vs))
}

func (r RowQuery) OrWhereIn(col string, vs ...any) RowQuery { return r.orWhere(inCond(false, col, vs)) }

func (r RowQuery) OrWhereNotIn(col string, vs ...any) RowQuery {
	return r.orWhere(inCond(true, col, vs))
}

// WhereNull and WhereNotNull filter on column nullness.
func (r RowQuery) WhereNull(col string) RowQuery      { return r.addWhere(nullCond(false, col)) }
func (r RowQuery) WhereNotNull(col string) RowQuery   { return r.addWhere(nullCond(true, col)) }
func (r RowQuery) OrWhereNull(col string) RowQuery    { return r.orWhere(nullCond(false, col)) }
func (r RowQuery) OrWhereNotNull(col string) RowQuery { return r.orWhere(nullCond(true, col)) }

// WhereBetween filters a column between lo and hi; WhereNotBetween outside.
func (r RowQuery) WhereBetween(col string, lo, hi any) RowQuery {
	return r.addWhere(betweenCond(false, col, lo, hi))
}

func (r RowQuery) WhereNotBetween(col string, lo, hi any) RowQuery {
	return r.addWhere(betweenCond(true, col, lo, hi))
}

func (r RowQuery) OrWhereBetween(col string, lo, hi any) RowQuery {
	return r.orWhere(betweenCond(false, col, lo, hi))
}

func (r RowQuery) OrWhereNotBetween(col string, lo, hi any) RowQuery {
	return r.orWhere(betweenCond(true, col, lo, hi))
}

// WhereRaw adds a condition from SQL with ? placeholders (whereRaw).
func (r RowQuery) WhereRaw(sql string, args ...any) RowQuery {
	return r.addWhere(rawCond(sql, args), nil)
}

func (r RowQuery) OrWhereRaw(sql string, args ...any) RowQuery {
	return r.orWhere(rawCond(sql, args), nil)
}

// WhereColumn compares two columns (whereColumn); WhereCond with EqCol and
// friends is the typed form.
func (r RowQuery) WhereColumn(first string, op Op, second string) RowQuery {
	return r.addWhere(columnCond(first, op, second), nil)
}

func (r RowQuery) OrWhereColumn(first string, op Op, second string) RowQuery {
	return r.orWhere(columnCond(first, op, second), nil)
}

// WhereExists keeps rows for which sub returns any row (whereExists);
// correlate sub to the outer table with WhereColumn on qualified names.
func (r RowQuery) WhereExists(sub RowQuery) RowQuery { return r.addWhere(existsCond(false, sub), nil) }

func (r RowQuery) WhereNotExists(sub RowQuery) RowQuery {
	return r.addWhere(existsCond(true, sub), nil)
}

func (r RowQuery) OrWhereExists(sub RowQuery) RowQuery { return r.orWhere(existsCond(false, sub), nil) }

func (r RowQuery) OrWhereNotExists(sub RowQuery) RowQuery {
	return r.orWhere(existsCond(true, sub), nil)
}

func inCond(not bool, col string, vs []any) (frag, Node) {
	node := List{Column: col, Not: not, Values: vs}
	if len(vs) == emptyLen {
		return func(b *SQL) { b.Write(map[bool]string{false: alwaysFalse, true: alwaysTrue}[not]) }, node
	}
	return func(b *SQL) {
		b.Ident(col)
		b.Write(map[bool]string{false: sqltext.In, true: keywordNotIn}[not])
		for i, v := range vs {
			if i > firstIndex {
				b.Write(sqltext.ListSeparator)
			}
			b.Arg(v)
		}
		b.Write(sqltext.CloseParen)
	}, node
}

func nullCond(not bool, col string) (frag, Node) {
	return func(b *SQL) {
		b.Ident(col)
		b.Write(map[bool]string{false: isNull, true: isNotNull}[not])
	}, NullTest{Column: col, Not: not}
}

func betweenCond(not bool, col string, lo, hi any) (frag, Node) {
	return func(b *SQL) {
		b.Ident(col)
		b.Write(map[bool]string{false: keywordBetween, true: keywordNotBetween}[not])
		b.Arg(lo)
		b.Write(keywordAnd)
		b.Arg(hi)
	}, Range{Column: col, Lo: lo, Hi: hi, Not: not}
}

func rawCond(sql string, args []any) frag {
	return func(b *SQL) { b.Raw(sql, args...) }
}

func columnCond(first string, op Op, second string) frag {
	return func(b *SQL) {
		if knownOp(b, op) {
			b.Ident(first)
			b.Write(sqltext.Space, string(op), sqltext.Space)
			b.Ident(second)
		}
	}
}

func existsCond(not bool, sub RowQuery) frag {
	return func(b *SQL) {
		b.Write(map[bool]string{false: existsOpen, true: notExistsOpen}[not])
		sub.render(b, selectOne)
		b.Write(sqltext.CloseParen)
	}
}

// addWhere ANDs a condition; a nil node marks it SQL-only.
func (r RowQuery) addWhere(f frag, node Node) RowQuery {
	r.where = append(slices.Clip(r.where), f)
	if node == nil {
		r.badNode = true
	} else {
		r.nodes = append(slices.Clip(r.nodes), node)
	}
	return r
}

// orWhere makes the query (everything so far) OR (this condition), in the
// document-store form too.
func (r RowQuery) orWhere(f frag, node Node) RowQuery {
	if len(r.where) == emptyLen {
		return r.addWhere(f, node)
	}
	first := r.where
	r.where = []frag{func(b *SQL) {
		writeJoined(b, keywordOr, []frag{func(b *SQL) { writeJoined(b, keywordAnd, first) }, f})
	}}
	if node == nil {
		r.badNode = true
		return r
	}
	r.nodes = []Node{Composite{Or: true, Parts: []Node{Composite{Parts: r.nodes}, node}}}
	return r
}

func writeFrags(b *SQL, parts []frag) {
	for i, p := range parts {
		if i > firstIndex {
			b.Write(sqltext.ListSeparator)
		}
		p(b)
	}
}

// writeJoined joins conditions with sep, each in parentheses of its own so
// that an OR inside one cannot take in its neighbours.
func writeJoined(b *SQL, sep string, conds []frag) {
	if len(conds) == singleCond {
		conds[firstIndex](b)
		return
	}
	for i, c := range conds {
		if i > firstIndex {
			b.Write(sep)
		}
		b.Write(sqltext.OpenParen)
		c(b)
		b.Write(sqltext.CloseParen)
	}
}

// Select limits the selected columns; default is *.
func (r RowQuery) Select(cols ...string) RowQuery {
	r.selects = make([]selectTerm, len(cols))
	for i, c := range cols {
		r.selects[i] = selectTerm{f: func(b *SQL) { b.Ident(c) }, col: c}
	}
	return r
}

// SelectCols selects typed columns, from any model, table-qualified so
// joined tables cannot make them ambiguous — completion after Users. lists
// exactly the valid columns. Column.As renames one in the result.
func (r RowQuery) SelectCols(cols ...Selectable) RowQuery {
	r.selects = make([]selectTerm, len(cols))
	for i, c := range cols {
		r.selects[i] = c.term()
	}
	return r
}

// SelectRaw adds a raw expression to the select list (selectRaw):
// SelectRaw("COUNT(*) AS n"). Arguments bind to ? placeholders.
func (r RowQuery) SelectRaw(sql string, args ...any) RowQuery {
	r.selects = append(slices.Clip(r.selects), selectTerm{f: func(b *SQL) { b.Raw(sql, args...) }})
	return r
}

func (r RowQuery) Distinct() RowQuery { r.distinct = true; return r }

// GroupBy groups by columns named as strings; GroupByCols by typed
// columns, table-qualified.
func (r RowQuery) GroupBy(cols ...string) RowQuery {
	for _, c := range cols {
		r.groups = append(slices.Clip(r.groups), identExpr(c).build)
	}
	return r
}

func (r RowQuery) GroupByCols(cols ...QualifiedColumn) RowQuery {
	for _, c := range cols {
		r.groups = append(slices.Clip(r.groups), c.build)
	}
	return r
}

// Having filters groups on a column or select alias (having('n', '>', 1));
// Postgres cannot see select aliases here, so prefer HavingCond there.
func (r RowQuery) Having(col string, op Op, v any) RowQuery {
	f, _ := r.cond(col, op, v)
	r.having = append(slices.Clip(r.having), f)
	return r
}

// HavingCond filters groups on typed conditions, aggregates included:
// HavingCond(orm.Count[User]().Gt(1)).
func (r RowQuery) HavingCond[M any](cs ...Cond[M]) RowQuery {
	for _, c := range cs {
		r.having = append(slices.Clip(r.having), c.f)
	}
	return r
}

// HavingRaw filters groups on SQL with ? placeholders (havingRaw).
func (r RowQuery) HavingRaw(sql string, args ...any) RowQuery {
	r.having = append(slices.Clip(r.having), func(b *SQL) { b.Raw(sql, args...) })
	return r
}

// Join joins a model's table on typed conditions over its columns, as on
// a model query: Join(Countries, Countries.ID.EqCol(Users.CountryID)).
// Both sides of EqCol must hold the same value type.
func (r RowQuery) Join[O any](t TableRef[O], on ...Cond[O]) RowQuery {
	r.joins = append(slices.Clip(r.joins), joinOn(innerJoin, t, on))
	return r
}

func (r RowQuery) LeftJoin[O any](t TableRef[O], on ...Cond[O]) RowQuery {
	r.joins = append(slices.Clip(r.joins), joinOn(leftJoin, t, on))
	return r
}

func (r RowQuery) RightJoin[O any](t TableRef[O], on ...Cond[O]) RowQuery {
	r.joins = append(slices.Clip(r.joins), joinOn(rightJoin, t, on))
	return r
}

func (r RowQuery) CrossJoin[O any](t TableRef[O]) RowQuery {
	r.joins = append(slices.Clip(r.joins), joinOn[O](crossJoin, t, nil))
	return r
}

// QualifiedColumn is a column of any model or value type that renders
// table-qualified in SQL — every orm.Column satisfies it — letting orm.From
// queries order and group by typed columns from any schema.
type QualifiedColumn interface {
	AnyExpr
	Name() string
}

// identExpr is a column named by a (possibly table-qualified) string.
type identExpr string

func (c identExpr) build(b *SQL) { b.Ident(string(c)) }
func (c identExpr) Name() string { return string(c) }

// OrderBy sorts ascending; OrderByDesc descending.
func (r RowQuery) OrderBy(col string) RowQuery { return r.order(col, identExpr(col), keywordAsc) }

func (r RowQuery) OrderByDesc(col string) RowQuery { return r.order(col, identExpr(col), keywordDesc) }

// OrderByCol sorts by a typed column, table-qualified like SelectCols,
// ascending; OrderByColDesc descending.
func (r RowQuery) OrderByCol(c QualifiedColumn) RowQuery { return r.order(c.Name(), c, keywordAsc) }

func (r RowQuery) OrderByColDesc(c QualifiedColumn) RowQuery {
	return r.order(c.Name(), c, keywordDesc)
}

func (r RowQuery) order(col string, e AnyExpr, dir string) RowQuery {
	r.orders = append(slices.Clip(r.orders), keysetTerm{e: e, col: col, desc: dir == keywordDesc})
	return r
}

// Latest sorts by col (default created_at) descending; Oldest ascending.
func (r RowQuery) Latest(col ...string) RowQuery {
	return r.OrderByDesc(cmp.Or(slices.Concat(col, []string{CreatedAtColumn})...))
}

func (r RowQuery) Oldest(col ...string) RowQuery {
	return r.OrderBy(cmp.Or(slices.Concat(col, []string{CreatedAtColumn})...))
}

// InRandomOrder shuffles the rows; it has no document-store form.
func (r RowQuery) InRandomOrder() RowQuery {
	r.orders = append(slices.Clip(r.orders), keysetTerm{e: randomOrder{}})
	return r
}

type randomOrder struct{}

func (randomOrder) build(b *SQL) { b.Write(b.Dialect.Random()) }

// Reorder drops every order so far.
func (r RowQuery) Reorder() RowQuery { r.orders = nil; return r }

// When applies fn when cond holds; Unless when it does not.
func (r RowQuery) When(cond bool, fn func(RowQuery) RowQuery) RowQuery {
	if cond {
		return fn(r)
	}
	return r
}

func (r RowQuery) Unless(cond bool, fn func(RowQuery) RowQuery) RowQuery { return r.When(!cond, fn) }

// LockForUpdate and SharedLock lock the selected rows until the
// transaction ends.
func (r RowQuery) LockForUpdate() RowQuery { r.lock.mode = ForUpdate; return r }
func (r RowQuery) SharedLock() RowQuery    { r.lock.mode = ForShare; return r }

// NoWait makes a locking read fail at once on a locked row (NOWAIT).
func (r RowQuery) NoWait() RowQuery { r.lock.wait = NoWait; return r }

// SkipLocked makes a locking read leave out locked rows (SKIP LOCKED).
func (r RowQuery) SkipLocked() RowQuery { r.lock.wait = SkipLocked; return r }

// Union appends other's rows, without duplicates; UnionAll keeps them.
// Orders and limits apply to the combined rows.
func (r RowQuery) Union(other RowQuery) RowQuery {
	r.unions = append(slices.Clip(r.unions), rowUnion{q: other})
	return r
}

func (r RowQuery) UnionAll(other RowQuery) RowQuery {
	r.unions = append(slices.Clip(r.unions), rowUnion{all: true, q: other})
	return r
}

// Limit takes at most n rows, n > 0; Offset skips n >= 0 rows. Other
// values fail the query when it runs.
func (r RowQuery) Limit(n int) RowQuery {
	r.limit, r.err = n, cmp.Or(r.err, limitErr(n))
	return r
}

func (r RowQuery) Offset(n int) RowQuery {
	r.offset, r.err = n, cmp.Or(r.err, offsetErr(n))
	return r
}

// ForPage limits the query to page (from 1) of perPage rows.
func (r RowQuery) ForPage(page, perPage int) RowQuery {
	return r.Limit(perPage).Offset(max(page-firstPage, noOffset) * perPage)
}

// Paginate returns page (from 1) of perPage rows with the total count, on
// every engine, document stores included; with GroupBy or Distinct the
// total counts groups or distinct rows.
func (r RowQuery) Paginate(perPage, page int) (Page[map[string]any], error) {
	ctx := r.context()
	return paginate(perPage, page, func() (int64, error) { return r.WithContext(ctx).Count() }, r.pageOf(ctx))
}

// SimplePaginate is Paginate without the count query: it only reports
// whether another page follows.
func (r RowQuery) SimplePaginate(perPage, page int) (SimplePage[map[string]any], error) {
	ctx := r.context()
	return simplePaginate(perPage, page, r.pageOf(ctx))
}

// pageOf fetches offset pages, ordered by the key column when the query
// has no order, so pages are stable.
func (r RowQuery) pageOf(ctx context.Context) func(limit, offset int) ([]map[string]any, error) {
	if len(r.orders) == emptyLen && len(r.groups) == emptyLen && !r.distinct && len(r.unions) == emptyLen {
		r = r.OrderBy(r.keyColumn())
	}
	return func(limit, offset int) ([]map[string]any, error) {
		return r.Limit(limit).Offset(offset).WithContext(ctx).Get()
	}
}

// CursorPaginate pages by the values of the ORDER BY columns (keyset
// pagination), the key column ascending when there is none; the next
// page starts after NextCursor. It runs on document stores too.
func (r RowQuery) CursorPaginate(perPage int, cursor string) (CursorPage[map[string]any], error) {
	ctx := r.context()
	if len(r.orders) == emptyLen {
		r = r.OrderBy(r.keyColumn())
	}
	if slices.ContainsFunc(r.orders, func(o keysetTerm) bool { return o.col == noColumn }) {
		return CursorPage[map[string]any]{}, fmt.Errorf(errFmtCursorRandomOrder, r.name)
	}
	terms := slices.Clone(r.orders)
	for i := range terms {
		if resultName(terms[i].col) != r.key {
			terms[i].nulls = NullsLast
		}
	}
	return cursorPaginate(perPage, cursor, terms,
		func(_ int, raw json.RawMessage) (any, error) { return jsonScalar(raw) },
		func(order []keysetTerm, after *Cond[rowModel], limit int) ([]map[string]any, error) {
			page := r.Limit(limit)
			page.orders = order
			if after != nil {
				page = page.addWhere(after.f, after.ir)
			}
			return page.WithContext(ctx).Get()
		},
		func(row map[string]any, i int) any { return cursorValue(row[resultName(terms[i].col)]) })
}

// rowModel is the model type of conditions a row query builds itself.
type rowModel struct{}

// resultName is the key a (possibly qualified) column has in a result row.
func resultName(col string) string {
	return col[strings.LastIndex(col, sqltext.QualifierSeparator)+len(sqltext.QualifierSeparator):]
}

// cursorValue is a row value as a cursor stores it: a time keeps its type
// (JSON would make it text, which SQLite then compares as text).
func cursorValue(v any) any {
	if t, ok := v.(time.Time); ok {
		return map[string]string{cursorTime: t.UTC().Format(time.RFC3339Nano)}
	}
	return v
}

const (
	cursorTime       = "$time"
	cursorTimeFields = 1
)

// jsonScalar decodes a cursor value into a driver-ready value: integers
// stay integers and times come back as times.
func jsonScalar(raw json.RawMessage) (any, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		return nil, err
	}
	if m, ok := v.(map[string]any); ok {
		text, isTime := m[cursorTime].(string)
		if !isTime || len(m) != cursorTimeFields {
			return nil, fmt.Errorf(errFmtCursorObject, raw)
		}
		return time.Parse(time.RFC3339Nano, text)
	}
	if n, ok := v.(json.Number); ok {
		if i, err := n.Int64(); err == nil {
			return i, nil
		}
		return n.Float64()
	}
	return v, nil
}

// keyColumn is the key column, qualified when joins could make it
// ambiguous.
func (r RowQuery) keyColumn() string {
	if len(r.joins) > emptyLen {
		return r.name + sqltext.QualifierSeparator + r.key
	}
	return r.key
}

// Chunk hands fn the rows size at a time, paging by offset; order the
// query for stable pages. Return ErrStop from fn to stop early.
func (r RowQuery) Chunk(size int, fn func([]map[string]any) error) error {
	ctx := r.context()
	return chunkPages(size, r.pageOf(ctx), fn)
}

// ChunkByID pages by the key column (WithKey, default "id"), which must be
// selected; safe when fn modifies the rows it gets.
func (r RowQuery) ChunkByID(size int, fn func([]map[string]any) error) error {
	ctx := r.context()
	return eachChunk(r.chunksByID(ctx, size), fn)
}

// Lazy streams rows chunk by chunk by key column (lazyById).
func (r RowQuery) Lazy(size int) iter.Seq2[map[string]any, error] {
	ctx := r.context()
	return flatten(r.chunksByID(ctx, size))
}

func (r RowQuery) chunksByID(ctx context.Context, size int) iter.Seq2[[]map[string]any, error] {
	col := r.keyColumn()
	page := r
	page.orders = nil
	page = page.OrderBy(col).Limit(size)
	return keysetChunks(size, func(after any) ([]map[string]any, error) {
		if after == nil {
			return page.WithContext(ctx).Get()
		}
		return page.Where(col, Gt, after).WithContext(ctx).Get()
	}, func(row map[string]any) (any, error) {
		if v := row[r.key]; v != nil {
			return v, nil
		}
		return nil, fmt.Errorf(errFmtChunkKey, r.name, r.key, r.key)
	})
}

// Cursor streams the rows of one query as they are read (cursor()).
func (r RowQuery) Cursor() iter.Seq2[map[string]any, error] {
	ctx := r.context()
	return func(yield func(map[string]any, error) bool) {
		if _, ok, err := r.docConn(ctx); err != nil || ok {
			flatten(func(yield func([]map[string]any, error) bool) { yield(r.WithContext(ctx).Get()) })(yield)
			return
		}
		rows, err := r.read(ctx, func(b *SQL) { r.render(b, nil) })
		if err != nil {
			yield(nil, err)
			return
		}
		defer closeRows(rows)
		if err := eachMap(rows, func(m map[string]any) bool { return yield(m, nil) }); err != nil {
			yield(nil, err)
		}
	}
}

// ToSQL renders the SELECT for the builder's connection, with its arguments.
func (r RowQuery) ToSQL() (string, []any, error) {
	return render(dialectOf(r.connName()), func(b *SQL) { r.render(b, nil) })
}

// render writes the SELECT; list, when set, replaces the select list.
func (r RowQuery) render(b *SQL, list frag) {
	if r.err != nil {
		b.fail(r.err)
	}
	b.Write(selectKeyword)
	if r.distinct {
		b.Write(distinctKeyword)
	}
	switch {
	case list != nil:
		list(b)
	case len(r.selects) == emptyLen:
		b.Write(wildcardColumn)
	default:
		for i, t := range r.selects {
			if i > firstIndex {
				b.Write(sqltext.ListSeparator)
			}
			t.build(b)
		}
	}
	b.Write(sqltext.From)
	r.writeTable(b)
	for _, j := range r.joins {
		j(b)
	}
	r.renderWhere(b)
	if len(r.groups) > emptyLen {
		b.Write(groupByKeyword)
		writeFrags(b, r.groups)
	}
	if len(r.having) > emptyLen {
		b.Write(havingKeyword)
		writeJoined(b, keywordAnd, r.having)
	}
	for i, u := range r.unions {
		branch := u.q
		branch.lock = rowLock{}
		writeUnion(b, u.all, i, len(branch.orders) > emptyLen || branch.limit > noLimit || branch.offset > noOffset, func(b *SQL) { branch.render(b, list) })
	}
	unionResult(b, len(r.unions) > emptyLen, func(b *SQL) {
		for i, o := range r.orders {
			b.Write(map[bool]string{true: sqltext.OrderBy, false: sqltext.ListSeparator}[i == firstIndex])
			if len(r.unions) > emptyLen && o.col != noColumn {
				o.e = identExpr(resultName(o.col))
			}
			o.write(b)
		}
	})
	b.Dialect.Limit(b, r.limit, r.offset)
	r.lock.render(b)
}

func (r RowQuery) writeTable(b *SQL) {
	if r.source != nil {
		r.source(b)
		return
	}
	b.Ident(r.name)
}

func (r RowQuery) renderWhere(b *SQL) {
	if r.err != nil {
		b.fail(r.err)
	}
	if len(r.where) == emptyLen {
		return
	}
	b.Write(sqltext.Where)
	writeJoined(b, keywordAnd, r.where)
}

// read runs f on the read pool, or the write pool for a locking read.
func (r RowQuery) read(ctx context.Context, f frag) (*resultRows, error) {
	if r.lock.mode != NoLock {
		return writeRows(ctx, r.connName(), f)
	}
	return readRows(ctx, r.connName(), f)
}

// docConn resolves the document store behind this builder's connection,
// if any.
func (r RowQuery) docConn(ctx context.Context) (DocStore, bool, error) {
	return docStoreFor(ctx, r.connName())
}

func (r RowQuery) plan(method string) (Plan, error) {
	p, err := r.planOf()
	if err != nil {
		return Plan{}, fmt.Errorf(errFmtMethodOnTable, method, r.name, err)
	}
	return p, nil
}

func (r RowQuery) planOf() (Plan, error) {
	if r.err != nil {
		return Plan{}, r.err
	}
	if len(r.joins) > emptyLen {
		return Plan{}, &ErrNotTranslatable{Reason: reasonJoins}
	}
	if r.distinct {
		return Plan{}, &ErrNotTranslatable{Reason: reasonDistinct}
	}
	if len(r.groups) > emptyLen || len(r.having) > emptyLen {
		return Plan{}, &ErrNotTranslatable{Reason: reasonGroupBy}
	}
	if len(r.unions) > emptyLen {
		return Plan{}, &ErrNotTranslatable{Reason: reasonUnions}
	}
	if r.lock.mode != NoLock {
		return Plan{}, &ErrNotTranslatable{Reason: reasonRowLocks}
	}
	if r.badNode {
		return Plan{}, &ErrNotTranslatable{Reason: reasonRowRawCondition}
	}
	if r.source != nil {
		return Plan{}, &ErrNotTranslatable{Reason: reasonRawSource}
	}
	p := Plan{Table: r.name, Key: r.key, Limit: r.limit, Offset: r.offset}
	for _, o := range r.orders {
		if o.col == noColumn {
			return Plan{}, &ErrNotTranslatable{Reason: reasonRandomOrder}
		}
		p.Orders = append(p.Orders, PlanOrder{Column: unqualified(o.col, r.name), Desc: o.desc, Nulls: o.nulls})
	}
	for _, t := range r.selects {
		if t.col == noColumn {
			return Plan{}, &ErrNotTranslatable{Reason: reasonComputedSelects}
		}
		if t.alias != noAlias {
			return Plan{}, &ErrNotTranslatable{Reason: reasonColumnAliases}
		}
		p.Columns = append(p.Columns, unqualified(t.col, r.name))
	}
	if len(r.nodes) > emptyLen {
		p.Where = unqualifiedNode(Composite{Parts: r.nodes}, r.name)
		if err := checkSameTable(p.Where, r.name); err != nil {
			return Plan{}, err
		}
	}
	return p, nil
}

// Get runs the query and returns every row as a map of column to value.
func (r RowQuery) Get() ([]map[string]any, error) {
	ctx := r.context()
	if ds, ok, err := r.docConn(ctx); err != nil {
		return nil, err
	} else if ok {
		p, err := r.plan(docOpQuery)
		if err != nil {
			return nil, err
		}
		start := time.Now()
		docs, err := ds.FindDocs(ctx, p)
		emitDoc(r.connName(), docOpFind, p, time.Since(start), err)
		return docs, err
	}
	rows, err := r.read(ctx, func(b *SQL) { r.render(b, nil) })
	if err != nil {
		return nil, err
	}
	defer closeRows(rows)
	return scanMaps(rows)
}

// Find returns the row whose key column (WithKey, default "id") is id, or
// ErrNotFound.
func (r RowQuery) Find(id any) (map[string]any, error) {
	ctx := r.context()
	return r.Where(r.keyColumn(), Eq, id).WithContext(ctx).First()
}

// Sole returns the only matching row: ErrNotFound for none,
// ErrMultipleRecords for more.
func (r RowQuery) Sole() (map[string]any, error) {
	ctx := r.context()
	return sole(r.Limit(soleProbe).WithContext(ctx).Get())
}

// Value returns col of the first row (value()), or ErrNotFound; ValueCol
// is the typed form.
func (r RowQuery) Value(col string) (any, error) {
	ctx := r.context()
	row, err := r.Select(col).WithContext(ctx).First()
	if err != nil {
		return nil, err
	}
	return row[resultName(col)], nil
}

func (r RowQuery) ValueCol[M any, K comparable, V any](c Column[M, K, V]) (V, error) {
	ctx := r.context()
	vs, err := r.Limit(oneRow).WithContext(ctx).PluckCol(c)
	if err != nil || len(vs) == emptyLen {
		var zero V
		return zero, cmp.Or(err, ErrNotFound)
	}
	return vs[firstIndex], nil
}

// InsertUsing inserts the rows sub selects into cols (insertUsing).
func (r RowQuery) InsertUsing(cols []string, sub RowQuery) (int64, error) {
	ctx := r.context()
	if err := r.writable(methodInsert); err != nil {
		return noCount, err
	}
	return insertUsing(ctx, r.connName(), r.name, cols, func(b *SQL) { sub.render(b, nil) })
}

// Explain returns the engine's plan for the query; document stores have
// none.
func (r RowQuery) Explain() ([]map[string]any, error) {
	ctx := r.context()
	return explainOn(ctx, r.connName(), func(b *SQL) { r.render(b, nil) })
}

// First returns the first row or ErrNotFound.
func (r RowQuery) First() (map[string]any, error) {
	ctx := r.context()
	rows, err := r.Limit(oneRow).WithContext(ctx).Get()
	if err != nil || len(rows) == emptyLen {
		return nil, cmp.Or(err, ErrNotFound)
	}
	return rows[firstIndex], nil
}

// Pluck returns one column per row.
func (r RowQuery) Pluck(col string) ([]any, error) {
	ctx := r.context()
	rows, err := r.Select(col).WithContext(ctx).Get()
	if err != nil {
		return nil, err
	}
	out := make([]any, len(rows))
	for i, row := range rows {
		out[i] = row[resultName(col)]
	}
	return out, nil
}

// PluckCol returns one typed column per row: PluckCol(Users.Email) is
// a []string.
func (r RowQuery) PluckCol[M any, K comparable, V any](c Column[M, K, V]) ([]V, error) {
	ctx := r.context()
	rows, err := r.SelectCols(c).WithContext(ctx).Get()
	if err != nil {
		return nil, err
	}
	out := make([]V, len(rows))
	for i, row := range rows {
		if err := (nullable{&out[i]}).Scan(row[c.name]); err != nil {
			return nil, fmt.Errorf(errFmtPluck, c.name, r.name, err)
		}
	}
	return out, nil
}

// Count returns the number of matching rows; with Distinct, the number of
// distinct selected rows; with GroupBy, the number of groups.
func (r RowQuery) Count() (int64, error) {
	ctx := r.context()
	if ds, ok, err := r.docConn(ctx); err != nil {
		return noCount, err
	} else if ok {
		p, err := r.plan(docOpCount)
		if err != nil {
			return noCount, err
		}
		start := time.Now()
		n, err := ds.CountDocs(ctx, p)
		emitDoc(r.connName(), docOpCount, p, time.Since(start), err)
		return n, err
	}
	r.orders, r.limit, r.offset = nil, noLimit, noOffset
	if r.distinct || len(r.groups) > emptyLen || len(r.unions) > emptyLen {
		var list frag
		if len(r.selects) == emptyLen && len(r.groups) > emptyLen {
			list = func(b *SQL) { writeFrags(b, r.groups) }
		}
		return scalarOn[int64](ctx, r.connName(), func(b *SQL) {
			b.Write(countFromOpen)
			r.render(b, list)
			b.Write(sqltext.CloseParen, sqltext.As)
			b.Ident(aggregateAlias)
		})
	}
	return rowScalar[int64](ctx, r, func(b *SQL) { b.Write(countAll) })
}

// Sum, Avg, Min and Max aggregate a column; the result type is chosen at
// the call site: Sum[int64]("karma"). The *Col forms infer it from a
// typed column. Document stores aggregate server-side where they can.
func (r RowQuery) Sum[V Number](col string) (V, error) {
	ctx := r.context()
	return rowAggregate[V](ctx, r, AggregateSum, identExpr(col))
}

func (r RowQuery) Avg(col string) (float64, error) {
	ctx := r.context()
	return rowAggregate[float64](ctx, r, AggregateAvg, identExpr(col))
}

func (r RowQuery) Min[V any](col string) (V, error) {
	ctx := r.context()
	return rowAggregate[V](ctx, r, AggregateMin, identExpr(col))
}

func (r RowQuery) Max[V any](col string) (V, error) {
	ctx := r.context()
	return rowAggregate[V](ctx, r, AggregateMax, identExpr(col))
}

// SumCol, AvgCol, MinCol and MaxCol aggregate a typed column:
// SumCol(Users.Karma) is an int64.
func (r RowQuery) SumCol[M any, K comparable, V Number](c Column[M, K, V]) (V, error) {
	ctx := r.context()
	return rowAggregate[V](ctx, r, AggregateSum, c)
}

func (r RowQuery) AvgCol[M any, K comparable, V Number](c Column[M, K, V]) (float64, error) {
	ctx := r.context()
	return rowAggregate[float64](ctx, r, AggregateAvg, c)
}

func (r RowQuery) MinCol[M any, K comparable, V any](c Column[M, K, V]) (V, error) {
	ctx := r.context()
	return rowAggregate[V](ctx, r, AggregateMin, c)
}

func (r RowQuery) MaxCol[M any, K comparable, V any](c Column[M, K, V]) (V, error) {
	ctx := r.context()
	return rowAggregate[V](ctx, r, AggregateMax, c)
}

func rowAggregate[V any](ctx context.Context, r RowQuery, agg Aggregate, c QualifiedColumn) (V, error) {
	var zero V
	method := strings.ToLower(agg.String())
	r.orders, r.limit, r.offset, r.distinct = nil, noLimit, noOffset, false
	if ds, ok, err := r.docConn(ctx); err != nil {
		return zero, err
	} else if ok {
		p, err := r.plan(method)
		if err != nil {
			return zero, err
		}
		p.Columns = nil
		return aggregateDocs[V](ctx, ds, r.connName(), p, agg, c.Name())
	}
	if len(r.groups) > emptyLen {
		return zero, fmt.Errorf(errFmtGroupedAggregate,
			method, r.name, agg.String()[:initialLen]+method[initialLen:])
	}
	if len(r.unions) > emptyLen {
		return zero, fmt.Errorf(errFmtUnionAggregate, method, r.name)
	}
	v, err := optionalOn[V](ctx, r.connName(), func(b *SQL) { r.render(b, func(b *SQL) { agg.build(b, c) }) })
	if err != nil {
		return zero, err
	}
	return aggregated(agg, v, r.name)
}

func rowScalar[V any](ctx context.Context, r RowQuery, list frag) (V, error) {
	return scalarOn[V](ctx, r.connName(), func(b *SQL) { r.render(b, list) })
}

// Exists reports whether any row matches; DoesntExist is its inverse.
func (r RowQuery) Exists() (bool, error) {
	ctx := r.context()
	if _, ok, err := r.docConn(ctx); err != nil {
		return false, err
	} else if ok {
		rows, err := r.Limit(oneRow).WithContext(ctx).Get()
		return len(rows) > emptyLen, err
	}
	rows, err := r.read(ctx, func(b *SQL) { r.Limit(oneRow).render(b, selectOne) })
	if err != nil {
		return false, err
	}
	defer closeRows(rows)
	return rows.Next(), rows.Err()
}

func (r RowQuery) DoesntExist() (bool, error) {
	ctx := r.context()
	ok, err := r.WithContext(ctx).Exists()
	return !ok, err
}

// Insert inserts the given rows as-is.
func (r RowQuery) Insert(ms ...map[string]any) error {
	ctx := r.context()
	return r.insertRows(ctx, methodInsert, mapRows(ms), conflict{})
}

// InsertCols inserts one row from typed assignments:
// InsertCols(Users.Name.Set("Ada"), Users.Email.Set("ada@example.com")).
func (r RowQuery) InsertCols[M any](sets ...Assignment[M]) error {
	ctx := r.context()
	return r.insertRows(ctx, methodInsert, [][]colSet{colSets(sets)}, conflict{})
}

// InsertOrIgnore inserts rows, skipping any that violate a unique
// constraint (on a document store: whose key, see WithKey, exists).
func (r RowQuery) InsertOrIgnore(ms ...map[string]any) error {
	ctx := r.context()
	return r.insertRows(ctx, methodInsertOrIgnore, mapRows(ms), conflict{kind: conflictIgnore})
}

// Upsert inserts rows, or updates the update columns (default: every
// inserted column outside uniqueBy) of the row a uniqueBy combination
// already names: Upsert(rows, []string{"email"}, "name").
func (r RowQuery) Upsert(ms []map[string]any, uniqueBy []string, update ...string) error {
	ctx := r.context()
	rows := mapRows(ms)
	if len(update) == emptyLen {
		update = slices.DeleteFunc(rowColumns(rows), func(c string) bool { return slices.Contains(uniqueBy, c) })
	}
	return r.insertRows(ctx, methodUpsert, rows, conflict{kind: conflictUpdate, uniqueBy: uniqueBy, update: update})
}

func (r RowQuery) insertRows(ctx context.Context, method string, rows [][]colSet, c conflict) error {
	if len(rows) == emptyLen {
		return nil
	}
	if err := r.writable(method); err != nil {
		return err
	}
	if ds, ok, err := r.docConn(ctx); err != nil {
		return err
	} else if ok {
		docs := make([]map[string]any, len(rows))
		for i, row := range rows {
			if docs[i], err = docFields(row); err != nil {
				return fmt.Errorf(errFmtMethodOnTable, method, r.name, err)
			}
		}
		return c.storeDocs(ctx, ds, r.connName(), r.name, docs, r.key)
	}
	cols := rowColumns(rows)
	return insertSQL(ctx, r.connName(), r.name, cols, alignRows(cols, rows), c, r.key)
}

// InsertGetID inserts one row and returns the database-generated key,
// from the key column ("id" unless changed with WithKey). Document stores
// generate no keys, so it has no document-store form.
func (r RowQuery) InsertGetID(m map[string]any) (int64, error) {
	ctx := r.context()
	if err := r.writable(methodInsert); err != nil {
		return noID, err
	}
	row := [][]colSet{mapSets(m)}
	cols := rowColumns(row)
	return insertGetID(ctx, r.connName(), r.name, r.key, func(b *SQL) { writeInsert(b, insertVerb, r.name, cols, row) })
}

func mapRows(ms []map[string]any) [][]colSet {
	rows := make([][]colSet, len(ms))
	for i, m := range ms {
		rows[i] = mapSets(m)
	}
	return rows
}

// mapSets is m as column sets in column order, so generated SQL is stable.
func mapSets(m map[string]any) []colSet {
	sets := make([]colSet, emptyLen, len(m))
	for _, c := range sortedKeys(m) {
		sets = append(sets, colSet{col: c, raw: m[c]})
	}
	return sets
}

// rowColumns is the sorted union of the columns rows set.
func rowColumns(rows [][]colSet) []string {
	cols := map[string]bool{}
	for _, row := range rows {
		for _, s := range row {
			cols[s.col] = true
		}
	}
	return sortedKeys(cols)
}

// alignRows orders each row's sets by cols; a column a row does not set is
// NULL in that row.
func alignRows(cols []string, rows [][]colSet) [][]colSet {
	aligned := make([][]colSet, len(rows))
	for i, row := range rows {
		out := make([]colSet, len(cols))
		for j, c := range cols {
			if k := slices.IndexFunc(row, func(s colSet) bool { return s.col == c }); k != notFound {
				out[j] = row[k]
			} else {
				out[j] = colSet{col: c}
			}
		}
		aligned[i] = out
	}
	return aligned
}

// sortedKeys returns the map's keys in order, so generated SQL is stable.
func sortedKeys[V any](m map[string]V) []string {
	return slices.Sorted(maps.Keys(m))
}

// Update sets the given values on every matching row and reports how many
// changed.
func (r RowQuery) Update(m map[string]any) (int64, error) {
	ctx := r.context()
	return r.update(ctx, mapSets(m))
}

// UpdateCols is Update with typed assignments:
// UpdateCols(Users.Name.Set("Ada"), Users.Karma.Set(5)). Unlike the
// model query's Update it leaves updated-at alone, as Update does.
func (r RowQuery) UpdateCols[M any](sets ...Assignment[M]) (int64, error) {
	ctx := r.context()
	return r.update(ctx, colSets(sets))
}

// Increment adds by to a column on every matching row; Decrement
// subtracts. Document stores apply them natively where they can ($inc on
// MongoDB).
func (r RowQuery) Increment[V Number](col string, by V) (int64, error) {
	ctx := r.context()
	return r.update(ctx, []colSet{increment(identExpr(col), col, by)})
}

func (r RowQuery) Decrement[V Number](col string, by V) (int64, error) {
	ctx := r.context()
	return r.update(ctx, []colSet{decrement(identExpr(col), col, by)})
}

func (r RowQuery) update(ctx context.Context, sets []colSet) (int64, error) {
	if len(sets) == emptyLen {
		return noCount, fmt.Errorf(errFmtNoColumnsToSet, r.name)
	}
	if err := r.writable(docOpUpdate); err != nil {
		return noCount, err
	}
	if ds, ok, err := r.docConn(ctx); err != nil {
		return noCount, err
	} else if ok {
		p, err := r.plan(docOpUpdate)
		if err != nil {
			return noCount, err
		}
		return updateDocs(ctx, ds, r.connName(), p, sets)
	}
	where := r.mutationWhere()
	return mutate(ctx, r.connName(), r.name, where, func(b *SQL) { writeUpdate(b, r.name, sets, where) })
}

// UpdateOrInsert updates the rows matching the query and attrs with
// values, or inserts attrs and values when none matches. Existence is
// checked first, so engines that count only changed rows (MySQL) or none
// (ClickHouse) do not insert duplicates.
func (r RowQuery) UpdateOrInsert(attrs, values map[string]any) error {
	ctx := r.context()
	match := r
	for _, c := range sortedKeys(attrs) {
		match = match.Where(c, Eq, attrs[c])
	}
	exists, err := match.WithContext(ctx).Exists()
	if err != nil {
		return err
	}
	if !exists {
		merged := maps.Clone(attrs)
		maps.Copy(merged, values)
		return r.WithContext(ctx).Insert(merged)
	}
	if len(values) == emptyLen {
		return nil
	}
	_, err = match.WithContext(ctx).Update(values)
	return err
}

// Delete removes every matching row and reports how many went.
func (r RowQuery) Delete() (int64, error) {
	ctx := r.context()
	if err := r.writable(docOpDelete); err != nil {
		return noCount, err
	}
	if ds, ok, err := r.docConn(ctx); err != nil {
		return noCount, err
	} else if ok {
		p, err := r.plan(docOpDelete)
		if err != nil {
			return noCount, err
		}
		return deleteDocs(ctx, ds, r.connName(), p)
	}
	where := r.mutationWhere()
	return mutate(ctx, r.connName(), r.name, where, func(b *SQL) { writeDelete(b, r.name, where) })
}

func (r RowQuery) mutationWhere() frag {
	if r.limit == noLimit && r.offset == noOffset {
		return r.renderWhere
	}
	return keyedWhere(r.key, func(b *SQL) { r.render(b, identExpr(r.keyColumn()).build) })
}

// scanMaps reads every remaining row into maps.
func scanMaps(rows *resultRows) ([]map[string]any, error) {
	var out []map[string]any
	err := eachMap(rows, func(m map[string]any) bool { out = append(out, m); return true })
	return out, err
}

// eachMap hands fn each remaining row as a fresh map, with []byte values
// converted to strings, until fn returns false.
func eachMap(rows *resultRows, fn func(map[string]any) bool) error {
	cols, err := rows.Columns()
	if err != nil {
		return err
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return err
		}
		row := make(map[string]any, len(cols))
		for i, c := range cols {
			if b, ok := vals[i].([]byte); ok {
				row[c] = string(b)
			} else {
				row[c] = vals[i]
			}
		}
		if !fn(row) {
			return nil
		}
	}
	return rows.Err()
}
