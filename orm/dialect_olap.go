package orm

import (
	"math"
	"strconv"
	"time"

	"github.com/stubbedev/storm/internal/engine"
	"github.com/stubbedev/storm/internal/sqltext"
)

// ---------------------------------------------------------------------------
// DuckDB: embedded analytical engine, Postgres-flavoured SQL with ?
// placeholders. Reads CSV/Parquet/JSON files straight from the builder, so
// it doubles as the flat-file backend (orm.FromRaw("read_csv(?)", "data.csv")).
// ---------------------------------------------------------------------------

const (
	duckdbUBigint         = "::UBIGINT"
	duckdbStrftime        = "strftime("
	duckdbDateFormat      = ", '%Y-%m-%d')"
	duckdbTimeFormat      = ", '%H:%M:%S')"
	duckdbDatePartOpen    = "CAST(date_part('"
	duckdbFormatEnd       = "', "
	duckdbAsInteger       = ") AS INTEGER)"
	duckdbJSONText        = " ->> "
	duckdbJSONValue       = " -> "
	duckdbBigint          = "BIGINT"
	duckdbDouble          = "DOUBLE"
	duckdbOr              = " OR "
	duckdbJSONArrayLength = "json_array_length"
	duckdbIsNotNull       = " IS NOT NULL"
	duckdbDeleteFrom      = "DELETE FROM "
	duckdbJSONContains    = "json_contains("
	duckdbCastOpen        = ", CAST("
	duckdbAsJSON          = " AS JSON))"
	duckdbArrayDistance   = "array_distance("
	duckdbCosineDistance  = "1 - array_cosine_similarity(CAST("
	duckdbNegInnerProduct = "-array_inner_product(CAST("
	duckdbCastArray       = "array_distance(CAST("
	duckdbFloatArrayOpen  = " AS FLOAT["
	duckdbFloatArrayList  = "]), CAST(["
	duckdbFloatArrayEnd   = "] AS FLOAT["
	duckdbFloatArrayClose = "]))"
)

type duckdbDialect struct{ sqliteDialect }

func (duckdbDialect) noSavepoints() {}

func (duckdbDialect) lateralJoins() bool { return true }

func (duckdbDialect) OrderNulls(b *SQL, e AnyExpr, desc bool, nulls Nulls) {
	orderNulls(b, e, desc, nulls)
}

// renderArg writes a uint64 above the int64 range as a UBIGINT literal:
// database/sql cannot bind it, and the text comes from the number itself.
func (duckdbDialect) renderArg(b *SQL, v any) bool {
	u, ok := v.(uint64)
	if !ok || u <= math.MaxInt64 {
		return false
	}
	b.Write(strconv.FormatUint(u, decimalBase), duckdbUBigint)
	return true
}

var DuckDB Dialect = duckdbDialect{}

func (duckdbDialect) Name() string { return engine.DuckDB }

var duckdbLexicon = lexicon{eStrings: true, dollarQuotes: true, nestedComments: true}

func (duckdbDialect) lexicon() lexicon { return duckdbLexicon }

func (duckdbDialect) Limit(b *SQL, l, o int) { limit(b, l, o, noClause) }

func (duckdbDialect) Bool(v bool) string { return strconv.FormatBool(v) }

func (duckdbDialect) DatePart(b *SQL, part string, e AnyExpr) {
	switch part {
	case datePartDate, datePartTime:
		b.Write(duckdbStrftime)
		e.build(b)
		b.Write(map[string]string{datePartDate: duckdbDateFormat, datePartTime: duckdbTimeFormat}[part])
	default:
		b.Write(duckdbDatePartOpen, part, duckdbFormatEnd)
		e.build(b)
		b.Write(duckdbAsInteger)
	}
}

func (duckdbDialect) JSONExtract(b *SQL, e AnyExpr, path []string, kind JSONKind) {
	castText(b, func(b *SQL) {
		b.Write(sqltext.OpenParen)
		e.build(b)
		b.Write(duckdbJSONText)
		b.Arg(jsonPath(path))
		b.Write(sqltext.CloseParen)
	}, kind, duckdbBigint, duckdbDouble)
}

func (duckdbDialect) JSONContains(b *SQL, e AnyExpr, v any) {
	b.Write(duckdbJSONContains)
	e.build(b)
	b.Write(duckdbCastOpen)
	jsonArg(b, v)
	b.Write(duckdbAsJSON)
}

func (duckdbDialect) JSONOverlaps(b *SQL, e AnyExpr, v any) {
	b.Write(sqltext.OpenParen)
	for i, x := range sliceOf(v) {
		if i > firstIndex {
			b.Write(duckdbOr)
		}
		duckdbDialect{}.JSONContains(b, e, x)
	}
	b.Write(sqltext.CloseParen)
}

func (duckdbDialect) JSONLength(b *SQL, e AnyExpr) {
	b.Write(duckdbJSONArrayLength + sqltext.OpenParen)
	e.build(b)
	b.Write(sqltext.CloseParen)
}

func (duckdbDialect) JSONHasKey(b *SQL, e AnyExpr, path []string) {
	nullForNull(b, e, func(b *SQL) {
		b.Write(sqltext.OpenParen)
		e.build(b)
		b.Write(duckdbJSONValue)
		b.Arg(jsonPath(path))
		b.Write(sqltext.CloseParen + duckdbIsNotNull)
	})
}

// FullText matches term anywhere in any of exprs, ignoring case like the
// other engines' natural-language search.
func (duckdbDialect) FullText(b *SQL, exprs []AnyExpr, term string) { likeAny(b, exprs, term) }

func (duckdbDialect) Like(b *SQL, e AnyExpr, pattern string, caseless, not bool) {
	standardLike(b, e, pattern, caseless, not)
}

func (d duckdbDialect) Truncate(table string) []string {
	return []string{duckdbDeleteFrom + quoteIdent(d, table)}
}

func (duckdbDialect) VectorDistance(b *SQL, e AnyExpr, arg any, m VectorMetric) {
	fs, ok := vectorOf(arg)
	if !ok {
		b.Write(duckdbArrayDistance)
		e.build(b)
		b.Write(sqltext.ListSeparator)
		b.Arg(arg)
		b.Write(sqltext.CloseParen)
		return
	}
	// array_distance needs both sides as the same fixed-size FLOAT[N]; a
	// bound parameter cannot match, so the query vector's components are
	// inlined as a literal array (our own floats, not user text).
	n := strconv.Itoa(len(fs))
	switch m {
	case Cosine:
		b.Write(duckdbCosineDistance)
	case InnerProduct:
		b.Write(duckdbNegInnerProduct)
	default:
		b.Write(duckdbCastArray)
	}
	e.build(b)
	b.Write(duckdbFloatArrayOpen + n + duckdbFloatArrayList)
	for i, f := range fs {
		if i > firstIndex {
			b.Write(sqltext.ListSeparator)
		}
		b.Write(strconv.FormatFloat(f, floatFormat, floatPrecision, floatBits))
	}
	b.Write(duckdbFloatArrayEnd + n + duckdbFloatArrayClose)
}

// ---------------------------------------------------------------------------
// ClickHouse: OLAP with a real SQL surface but different physics — no
// transactions, mutations instead of UPDATE, MergeTree engines. Queries,
// inserts and deletes translate; updates run as ALTER TABLE ... UPDATE and
// auto-increment keys are not available (use explicit or UUID keys).
// ---------------------------------------------------------------------------

const (
	clickhouseBackslashQuotes = "'\"`"
	clickhouseRandom          = "rand()"
	clickhouseNot             = " NOT"
	clickhouseLike            = " LIKE "
	clickhouseILike           = " ILIKE "
	clickhouseLimit           = " LIMIT "
	clickhouseOffset          = " OFFSET "
	clickhouseUnboundedLimit  = "18446744073709551615"
	clickhouseToDate          = "CAST(toDate("
	clickhouseAsString        = ") AS String)"
	clickhouseFormatDateTime  = "formatDateTime("
	clickhouseTimeFormat      = ", '%H:%i:%S')"
	clickhouseToYear          = "toYear("
	clickhouseToMonth         = "toMonth("
	clickhouseToDayOfMonth    = "toDayOfMonth("
	clickhouseJSONValue       = "JSON_VALUE("
	clickhouseToInt64         = "toInt64OrNull("
	clickhouseToFloat64       = "toFloat64OrNull("
	clickhouseIsTrue          = " = 'true', true, "
	clickhouseIsFalse         = " = 'false', false, NULL)"
	clickhouseIfNull          = "ifNull("
	clickhouseEmptyDocument   = ", '')"
	clickhouseHasAny          = "hasAny(JSONExtractArrayRaw("
	clickhouseArrayOpen       = "), ["
	clickhouseArrayCallClose  = "])"
	clickhouseJSONLength      = "JSONLength("
	clickhouseJSONHas         = "JSONHas("
	clickhouseIfIsNull        = "if(isNull("
	clickhouseThenNull        = "), NULL, "
	clickhousePosition        = "positionCaseInsensitiveUTF8("
	clickhouseOr              = " OR "
	clickhouseFound           = ") > 0"
	clickhouseTime            = "2006-01-02 15:04:05.000000000"
	clickhouseToDateTime64    = "toDateTime64('"
	clickhouseDateTime64Close = "', 9, 'UTC')"
	clickhouseInsertSettings  = "SETTINGS date_time_input_format = 'best_effort'"
	clickhouseUpdate          = " UPDATE"
	clickhouseTruncate        = "TRUNCATE TABLE "
	clickhouseDeleteFrom      = "DELETE FROM "
	clickhouseMutationsSync   = " SETTINGS mutations_sync = 2"
	clickhouseL2Distance      = "L2Distance("
	clickhouseCosineDistance  = "cosineDistance("
	clickhouseNegDotProduct   = "-dotProduct("
)

type clickhouseDialect struct{ sqliteDialect }

var ClickHouse Dialect = clickhouseDialect{}

func (clickhouseDialect) Name() string { return engine.ClickHouse }

var clickhouseLexicon = lexicon{
	backslashQuotes: clickhouseBackslashQuotes,
	dollarQuotes:    true,
	nestedComments:  true,
	hashComments:    hashBeforeSpaceOrBang,
}

func (clickhouseDialect) lexicon() lexicon { return clickhouseLexicon }

func (clickhouseDialect) IdentQuote() byte { return sqltext.Backtick }

func (clickhouseDialect) Returning() bool { return false }

func (clickhouseDialect) AutoKeys() bool { return false }

func (clickhouseDialect) Lock(LockMode, LockWait) string { return noClause }

func (clickhouseDialect) Random() string { return clickhouseRandom }

func (clickhouseDialect) OrderNulls(b *SQL, e AnyExpr, desc bool, nulls Nulls) {
	orderNulls(b, e, desc, nulls)
}

// Like on ClickHouse, whose LIKE is case-sensitive, ILIKE caseless, and
// backslash the fixed escape.
func (clickhouseDialect) Like(b *SQL, e AnyExpr, pattern string, caseless, not bool) {
	e.build(b)
	b.Write(map[bool]string{true: clickhouseNot, false: noClause}[not])
	b.Write(map[bool]string{true: clickhouseILike, false: clickhouseLike}[caseless])
	b.Arg(pattern)
}

func (clickhouseDialect) Limit(b *SQL, l, o int) {
	if l > noLimit {
		b.Write(clickhouseLimit)
		b.Write(intText(l))
	} else if o > noOffset {
		b.Write(clickhouseLimit + clickhouseUnboundedLimit)
	}
	if o > noOffset {
		b.Write(clickhouseOffset)
		b.Write(intText(o))
	}
}

func (clickhouseDialect) DatePart(b *SQL, part string, e AnyExpr) {
	switch part {
	case datePartDate:
		b.Write(clickhouseToDate)
		e.build(b)
		b.Write(clickhouseAsString)
	case datePartTime:
		b.Write(clickhouseFormatDateTime)
		e.build(b)
		b.Write(clickhouseTimeFormat)
	case datePartYear:
		b.Write(clickhouseToYear)
		e.build(b)
		b.Write(sqltext.CloseParen)
	case datePartMonth:
		b.Write(clickhouseToMonth)
		e.build(b)
		b.Write(sqltext.CloseParen)
	case datePartDay:
		b.Write(clickhouseToDayOfMonth)
		e.build(b)
		b.Write(sqltext.CloseParen)
	}
}

// JSONExtract reads through JSON_VALUE, which yields text; ClickHouse's
// *OrNull conversions turn it into the kind, NULL where it does not parse.
func (clickhouseDialect) JSONExtract(b *SQL, e AnyExpr, path []string, kind JSONKind) {
	text := func(b *SQL) {
		b.Write(clickhouseJSONValue)
		clickhouseDocument(b, e)
		b.Write(sqltext.ListSeparator)
		b.Arg(jsonPath(path))
		b.Write(sqltext.CloseParen)
	}
	switch kind {
	case JSONInt:
		b.Write(clickhouseToInt64)
		text(b)
		b.Write(sqltext.CloseParen)
	case JSONFloat:
		b.Write(clickhouseToFloat64)
		text(b)
		b.Write(sqltext.CloseParen)
	case JSONBool:
		b.Write(clickhouseMultiIf)
		text(b)
		b.Write(clickhouseIsTrue)
		text(b)
		b.Write(clickhouseIsFalse)
	default:
		text(b)
	}
}

// clickhouseDocument is e as a non-Nullable string: ClickHouse's JSON
// functions refuse Nullable arguments, so NULL reads as an empty document
// here and callers propagate the NULL themselves.
func clickhouseDocument(b *SQL, e AnyExpr) {
	b.Write(clickhouseIfNull)
	e.build(b)
	b.Write(clickhouseEmptyDocument)
}

// JSONContains and JSONOverlaps compare array elements in their raw JSON
// form, so strings and numbers both match exactly.
func (clickhouseDialect) JSONContains(b *SQL, e AnyExpr, v any) {
	clickhouseDialect{}.JSONOverlaps(b, e, []any{v})
}

func (clickhouseDialect) JSONOverlaps(b *SQL, e AnyExpr, v any) {
	clickhouseNullForNull(b, e, func(b *SQL) {
		b.Write(clickhouseHasAny)
		clickhouseDocument(b, e)
		b.Write(clickhouseArrayOpen)
		for i, x := range sliceOf(v) {
			if i > firstIndex {
				b.Write(sqltext.ListSeparator)
			}
			jsonArg(b, x)
		}
		b.Write(clickhouseArrayCallClose)
	})
}

func (clickhouseDialect) JSONLength(b *SQL, e AnyExpr) {
	clickhouseNullForNull(b, e, func(b *SQL) {
		b.Write(clickhouseJSONLength)
		clickhouseDocument(b, e)
		b.Write(sqltext.CloseParen)
	})
}

func (clickhouseDialect) JSONHasKey(b *SQL, e AnyExpr, path []string) {
	clickhouseNullForNull(b, e, func(b *SQL) {
		b.Write(clickhouseJSONHas)
		clickhouseDocument(b, e)
		for _, p := range path {
			b.Write(sqltext.ListSeparator)
			b.Arg(p)
		}
		b.Write(sqltext.CloseParen)
	})
}

// clickhouseNullForNull is nullForNull in ClickHouse's if(), whose result
// type is Nullable where CASE could not mix NULL with the test's type.
func clickhouseNullForNull(b *SQL, e AnyExpr, f frag) {
	b.Write(clickhouseIfIsNull)
	e.build(b)
	b.Write(clickhouseThenNull)
	f(b)
	b.Write(sqltext.CloseParen)
}

func (clickhouseDialect) FullText(b *SQL, exprs []AnyExpr, term string) {
	b.Write(sqltext.OpenParen)
	for i, e := range exprs {
		if i > firstIndex {
			b.Write(clickhouseOr)
		}
		b.Write(clickhousePosition)
		e.build(b)
		b.Write(sqltext.ListSeparator)
		b.Arg(term)
		b.Write(clickhouseFound)
	}
	b.Write(sqltext.CloseParen)
}

func (d clickhouseDialect) Truncate(table string) []string {
	return []string{clickhouseTruncate + quoteIdent(d, table)}
}

// renderArg writes times with their full fraction: the driver binds a
// time.Time at whole seconds, dropping what a DateTime64 column stores.
// In an INSERT's VALUES the time is a string the insert settings parse
// into either column type; elsewhere it is a DateTime64 expression, which
// compares and assigns to both. Either way the text comes from the time
// value, never from input.
func (clickhouseDialect) renderArg(b *SQL, v any) bool {
	t, ok := v.(time.Time)
	if p, isPtr := v.(*time.Time); isPtr && p != nil {
		t, ok = *p, true
	}
	if !ok {
		return false
	}
	text := t.UTC().Format(clickhouseTime)
	if b.values {
		b.Write(string(sqltext.SingleQuote), text, string(sqltext.SingleQuote))
	} else {
		b.Write(clickhouseToDateTime64, text, clickhouseDateTime64Close)
	}
	return true
}

// insertSettings lets the VALUES time strings carry fractional seconds
// into DateTime columns too (which drop them).
func (clickhouseDialect) insertSettings() string {
	return clickhouseInsertSettings
}

func (clickhouseDialect) UpdatePrefix(b *SQL, table string) {
	b.plain = true // mutations reject qualified columns in WHERE
	b.Write(sqltext.AlterTable)
	b.Ident(table)
	b.Write(clickhouseUpdate)
}

func (clickhouseDialect) DeletePrefix(b *SQL, table string) {
	b.plain = true
	b.Write(clickhouseDeleteFrom)
	b.Ident(table)
}

// ClickHouse has no unique constraints, so upserts and insertOrIgnore
// resolve collisions by reading keys first, and its driver reports no
// affected rows for mutations.
func (clickhouseDialect) emulatesConflicts()  {}
func (clickhouseDialect) uncountedMutations() {}
func (clickhouseDialect) noTransactions()     {}

// mutationSuffix makes ClickHouse mutations synchronous.
func (clickhouseDialect) mutationNeedsWhere() {}

// explicitUnionDistinct: ClickHouse rejects a bare UNION unless the
// server sets union_default_mode.
func (clickhouseDialect) explicitUnionDistinct() {}

func (clickhouseDialect) mutationSuffix(b *SQL) {
	b.Write(clickhouseMutationsSync)
}

// VectorDistance binds the query vector as an array, which the driver
// sends as an Array(Float64) literal; inner product is negated so smaller
// still means nearer, as pgvector's <#> does.
func (clickhouseDialect) VectorDistance(b *SQL, e AnyExpr, arg any, m VectorMetric) {
	b.Write(map[VectorMetric]string{L2: clickhouseL2Distance, Cosine: clickhouseCosineDistance, InnerProduct: clickhouseNegDotProduct}[m])
	e.build(b)
	b.Write(sqltext.ListSeparator)
	if fs, ok := vectorOf(arg); ok {
		b.Arg(fs)
	} else {
		b.Arg(arg)
	}
	b.Write(sqltext.CloseParen)
}

func intText(n int) string { return strconv.Itoa(n) }

func sliceOf(v any) []any {
	if vs, ok := v.([]any); ok {
		return vs
	}
	return []any{v}
}
