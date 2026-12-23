package orm

import (
	"errors"
	"strings"

	"github.com/stubbedev/storm/internal/sqltext"
)

// Plan is the engine-independent form of a query: what document stores
// (MongoDB, Qdrant) translate instead of SQL. It is built from the typed
// builder, so the same Users.Where(Users.Karma.Gt(10)).Limit(5) runs on
// Postgres or MongoDB unchanged. SQL-only features (joins, unions, raw
// fragments) make a plan untranslatable, and the store reports which part.
type Plan struct {
	Table   string
	Key     string       // the column identifying a document
	Columns []string     // empty: all columns
	Where   Node         // nil: no filter
	Orders  []PlanOrder  // column orders
	Vector  *VectorOrder // nearest-neighbour order, when any
	Limit   int
	Offset  int
}

const (
	noKey = ""
)

// PlanOrder is one ORDER BY term.
type PlanOrder struct {
	Column string
	Desc   bool
	Nulls  Nulls
}

// Nulls is where an order puts NULLs and missing values.
type Nulls int

const (
	// NullsDefault leaves them where the engine sorts them.
	NullsDefault Nulls = iota
	// NullsFirst sorts them before every value.
	NullsFirst
	// NullsLast sorts them after every value.
	NullsLast
)

// VectorOrder is a nearest-neighbour search: rows ranked by distance from
// Floats under Metric (Qdrant search, pgvector KNN).
type VectorOrder struct {
	Column string
	Floats []float64
	Metric VectorMetric
}

// Node is a condition in a Plan.
type Node interface{ node() }

// Field compares one column to one value: =, <>, >, >=, <, <=, LIKE.
type Field struct {
	Table  string // owning table, for detecting joined columns
	Column string
	Op     string
	Value  any
}

// List is IN / NOT IN over values.
type List struct {
	Table  string
	Column string
	Not    bool
	Values []any
}

// Range is BETWEEN.
type Range struct {
	Table  string
	Column string
	Lo, Hi any
	Not    bool
}

// NullTest is IS NULL / IS NOT NULL.
type NullTest struct {
	Table  string
	Column string
	Not    bool
}

// Composite is AND / OR over parts.
type Composite struct {
	Or    bool
	Parts []Node
}

// Negate is NOT part.
type Negate struct{ Part Node }

func (Field) node()     {}
func (List) node()      {}
func (Range) node()     {}
func (NullTest) node()  {}
func (Composite) node() {}
func (Negate) node()    {}

var negatedOps = map[string]string{
	string(Eq): string(Neq), string(Neq): string(Eq), string(neqAlias): string(Eq),
	string(Gt): string(Lte), string(Gte): string(Lt), string(Lt): string(Gte), string(Lte): string(Gt),
	string(Like): string(NotLike), string(NotLike): string(Like), string(ILike): string(NotILike), string(NotILike): string(ILike),
}

// lowerNegations rewrites n so negation sits only in leaves, as SQL's
// three-valued logic evaluates it: a row matches where the condition is
// true, so NOT (a = 1) is a <> 1 and, like it, never matches a null a.
// Stores then only need null-excluding negative leaves. A leaf with an
// operator it cannot invert stays wrapped in Negate for the store to
// refuse.
func lowerNegations(n Node, negate bool) Node {
	switch c := n.(type) {
	case Field:
		if !negate {
			return c
		}
		op, ok := negatedOps[c.Op]
		if !ok {
			return Negate{Part: c}
		}
		c.Op = op
		return c
	case List:
		c.Not = c.Not != negate
		return c
	case Range:
		c.Not = c.Not != negate
		return c
	case NullTest:
		c.Not = c.Not != negate
		return c
	case Composite:
		parts := make([]Node, len(c.Parts))
		for i, p := range c.Parts {
			parts[i] = lowerNegations(p, negate)
		}
		return Composite{Or: c.Or != negate, Parts: parts}
	case Negate:
		return lowerNegations(c.Part, !negate)
	}
	if negate {
		return Negate{Part: n}
	}
	return n
}

// planColumns lists every column p names: its key, conditions, orders and
// projection.
func planColumns(p Plan) []string {
	cols := append([]string{}, p.Columns...)
	for _, o := range p.Orders {
		cols = append(cols, o.Column)
	}
	var walk func(Node)
	walk = func(n Node) {
		switch c := n.(type) {
		case Field:
			cols = append(cols, c.Column)
		case List:
			cols = append(cols, c.Column)
		case Range:
			cols = append(cols, c.Column)
		case NullTest:
			cols = append(cols, c.Column)
		case Composite:
			for _, part := range c.Parts {
				walk(part)
			}
		case Negate:
			walk(c.Part)
		}
	}
	walk(p.Where)
	if p.Key != noKey {
		cols = append(cols, p.Key)
	}
	return cols
}

// unqualified strips a "table." prefix naming table itself from col, the
// form a row query on a document store accepts as SQL does; any other dot
// stays, as the nested-field path both stores read it as.
func unqualified(col, table string) string {
	if prefix, rest, ok := strings.Cut(col, sqltext.QualifierSeparator); ok && prefix == table {
		return rest
	}
	return col
}

// unqualifiedNode is n with unqualified applied to every column.
func unqualifiedNode(n Node, table string) Node {
	switch c := n.(type) {
	case Field:
		c.Column = unqualified(c.Column, table)
		return c
	case List:
		c.Column = unqualified(c.Column, table)
		return c
	case Range:
		c.Column = unqualified(c.Column, table)
		return c
	case NullTest:
		c.Column = unqualified(c.Column, table)
		return c
	case Composite:
		parts := make([]Node, len(c.Parts))
		for i, p := range c.Parts {
			parts[i] = unqualifiedNode(p, table)
		}
		return Composite{Or: c.Or, Parts: parts}
	case Negate:
		return Negate{Part: unqualifiedNode(c.Part, table)}
	}
	return n
}

// notTranslatable marks SQL-only conditions (raw SQL, subqueries, joins on
// other tables, JSON functions) so document stores can name the offender.
type notTranslatable struct{ reason string }

func (notTranslatable) node() {}

// ErrNotTranslatable reports a query part that has no equivalent on a
// document store: joins, subqueries, unions, raw SQL fragments and the like.
type ErrNotTranslatable struct{ Reason string }

const errNotTranslatablePrefix = "orm: not supported on a document store: "

func (e *ErrNotTranslatable) Error() string {
	return errNotTranslatablePrefix + e.Reason
}

// IsNotTranslatable reports whether err is a document-store translation
// refusal.
func IsNotTranslatable(err error) bool {
	var e *ErrNotTranslatable
	return errors.As(err, &e)
}
