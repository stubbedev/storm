package orm

import (
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/stubbedev/storm/internal/engine"
	"github.com/stubbedev/storm/internal/sqltext"
)

const (
	keywordNot      = " NOT"
	keywordLike     = " LIKE "
	keywordILike    = " ILIKE "
	escapeBackslash = ` ESCAPE '\'`
	keywordOr       = " OR "
	keywordAnd      = " AND "
	keywordAsc      = " ASC"
	keywordDesc     = " DESC"
	keywordLimit    = " LIMIT "
	keywordOffset   = " OFFSET "
	isNull          = " IS NULL"
	isNotNull       = " IS NOT NULL"
	insertVerb      = "INSERT"
	castOpen        = "CAST("
	lowerFn         = "LOWER"
	upperFn         = "UPPER"
	intTrue         = "1"
)

const (
	noWaitClause           = " NOWAIT"
	skipLockedClause       = " SKIP LOCKED"
	errLockWaitWithoutLock = "orm: NoWait and SkipLocked need LockForUpdate or SharedLock"
)

const (
	driverSQLite3  = "sqlite3"
	driverLibSQL   = "libsql"
	driverPgx      = "pgx"
	driverPq       = "pq"
	driverDuckDBGo = "duckdb-go"
)

const (
	onConflictClause    = " ON CONFLICT"
	conflictTargetOpen  = " ("
	doNothing           = " DO NOTHING"
	doUpdateSet         = " DO UPDATE SET "
	excludedColumn      = " = excluded."
	nullsLastClause     = " NULLS LAST"
	nullsFirstClause    = " NULLS FIRST"
	quotePairLen        = 2
	jsonPathRoot        = "$"
	jsonPathSeparator   = "."
	caseWhen            = "CASE WHEN "
	thenNullElse        = " IS NULL THEN NULL ELSE "
	caseEnd             = " END"
	caseOpen            = "CASE "
	jsonBoolCases       = " WHEN 'true' THEN TRUE WHEN 'false' THEN FALSE END"
	errFmtJSONCondition = "orm: %T in a JSON condition cannot be encoded: %w"
)

// Dialect is everything that differs between database engines. Pick one per
// connection; the same query then renders for that engine.
type Dialect interface {
	Name() string
	Placeholder(n int) string
	IdentQuote() byte
	Bool(v bool) string
	// Returning reports whether INSERT ... RETURNING is supported; if not,
	// LastInsertId is used for auto-incrementing keys.
	Returning() bool
	// AutoKeys reports whether the engine generates integer keys; when not,
	// models on this engine need uuid, ulid or manual keys.
	AutoKeys() bool
	// InsertVerb is "INSERT" or e.g. MySQL's "INSERT IGNORE" when ignore is set.
	InsertVerb(ignore bool) string
	// OnConflict writes the upsert / insert-or-ignore clause.
	OnConflict(b *SQL, ignore bool, uniqueBy, update []string)
	Lock(mode LockMode, wait LockWait) string
	// Limit writes LIMIT/OFFSET; zero means absent.
	Limit(b *SQL, limit, offset int)
	// OrderNulls writes an ORDER BY term for e that sorts NULLs first or
	// last, in either direction.
	OrderNulls(b *SQL, e AnyExpr, desc bool, nulls Nulls)
	Random() string
	Avg(b *SQL, e AnyExpr)
	// DatePart extracts "date", "time", "year", "month" or "day" from e.
	DatePart(b *SQL, part string, e AnyExpr)
	// JSONExtract reads path from the JSON in e as kind.
	JSONExtract(b *SQL, e AnyExpr, path []string, kind JSONKind)
	JSONContains(b *SQL, e AnyExpr, v any)
	// JSONOverlaps writes a test that the JSON array in e and v share an
	// element (whereJsonOverlaps).
	JSONOverlaps(b *SQL, e AnyExpr, v any)
	JSONLength(b *SQL, e AnyExpr)
	JSONHasKey(b *SQL, e AnyExpr, path []string)
	// Like writes a LIKE match of e against pattern (% and _ wildcards, \
	// escaping them), case-sensitive unless caseless, negated when not.
	Like(b *SQL, e AnyExpr, pattern string, caseless, not bool)
	// FullText writes a full text match of term against exprs (whereFullText).
	FullText(b *SQL, exprs []AnyExpr, term string)
	// VectorDistance orders by the distance between the vector expression e
	// and arg under the metric (nearest-neighbour search).
	VectorDistance(b *SQL, e AnyExpr, arg any, m VectorMetric)
	// UpdatePrefix starts an UPDATE statement for table including the SET
	// keyword; ClickHouse's is ALTER TABLE ... UPDATE (no SET).
	UpdatePrefix(b *SQL, table string)
	// DeletePrefix starts a DELETE statement for table.
	DeletePrefix(b *SQL, table string)
	// Truncate empties a table and resets its auto-increment counter.
	Truncate(table string) []string
}

// LockMode is a pessimistic row lock.
type LockMode int

const (
	NoLock LockMode = iota
	ForUpdate
	ForShare
)

// LockWait is what a locking read does about rows another transaction has
// locked.
type LockWait int

const (
	// WaitForLocks blocks until the rows are released (the default).
	WaitForLocks LockWait = iota
	// NoWait fails at once instead (NOWAIT).
	NoWait
	// SkipLocked leaves the locked rows out (SKIP LOCKED), as a job queue's
	// workers do to take different jobs.
	SkipLocked
)

// rowLock is a query's lock: its mode and what it does about rows that are
// locked already.
type rowLock struct {
	mode LockMode
	wait LockWait
}

func (l rowLock) render(b *SQL) {
	if l.wait != WaitForLocks && l.mode == NoLock {
		b.fail(errors.New(errLockWaitWithoutLock))
		return
	}
	b.Write(b.Dialect.Lock(l.mode, l.wait))
}

// lockClause appends the wait policy to a lock clause; no lock is no clause.
func lockClause(clause string, w LockWait) string {
	if clause == noClause {
		return noClause
	}
	return clause + map[LockWait]string{NoWait: noWaitClause, SkipLocked: skipLockedClause}[w]
}

var (
	SQLite   Dialect = sqliteDialect{}
	Postgres Dialect = postgresDialect{}
	MySQL    Dialect = mysqlDialect{}
	MariaDB  Dialect = mariadbDialect{}
)

// DialectFor maps a database/sql driver name to a dialect.
func DialectFor(driver string) (Dialect, bool) {
	switch driver {
	case engine.SQLite, driverSQLite3, driverLibSQL:
		return SQLite, true
	case engine.Postgres, driverPgx, driverPq:
		return Postgres, true
	case engine.MySQL:
		return MySQL, true
	case engine.MariaDB:
		return MariaDB, true
	case engine.DuckDB, driverDuckDBGo:
		return DuckDB, true
	case engine.ClickHouse:
		return ClickHouse, true
	}
	return nil, false
}

// ---------------------------------------------------------------------------

const (
	sqliteUnboundedLimit       = "-1"
	sqliteTrue                 = "1"
	sqliteFalse                = "0"
	sqliteInsert               = "INSERT"
	sqliteRandom               = "RANDOM()"
	sqliteJSONArrayLength      = "json_array_length"
	sqliteYearFormat           = "%Y"
	sqliteMonthFormat          = "%m"
	sqliteDayFormat            = "%d"
	sqliteStrftimeOpen         = "CAST(strftime('"
	sqliteFormatEnd            = "', "
	sqliteAsInteger            = ") AS INTEGER)"
	sqliteJSONExtract          = "json_extract("
	sqliteJSONType             = "json_type("
	sqliteIsNotNull            = " IS NOT NULL"
	sqliteNot                  = " NOT"
	sqliteLike                 = " LIKE "
	sqliteEscapeBackslash      = ` ESCAPE '\'`
	sqliteGlob                 = " GLOB "
	sqliteGlobAnyRun           = '*'
	sqliteGlobOneChar          = '?'
	sqliteGlobClassOpen        = '['
	sqliteGlobClassClose       = "]"
	sqliteDeleteFrom           = "DELETE FROM "
	sqliteUpdate               = "UPDATE "
	sqliteSet                  = " SET"
	sqliteUnsupportedMetric    = "orm_vector_metric_unsupported("
	sqliteVectorComponentOpen  = "(je.value - json_extract("
	sqliteVectorComponentClose = ", '$[' || je.key || ']'))"
	sqliteVectorSumOpen        = "sqrt((SELECT sum("
	sqliteVectorTimes          = " * "
	sqliteVectorFromEach       = ") FROM json_each("
	sqliteVectorClose          = ") je))"
	sqliteJSONEachExists       = "EXISTS (SELECT 1 FROM json_each("
	sqliteJSONEachValueIn      = ") WHERE value IN ("
	errFmtReadingArgument      = "orm: reading the value of a %T argument: %w"
)

type sqliteDialect struct{}

func (sqliteDialect) Name() string           { return engine.SQLite }
func (sqliteDialect) lexicon() lexicon       { return lexicon{bracketIdents: true} }
func (sqliteDialect) Placeholder(int) string { return string(sqltext.Placeholder) }
func (sqliteDialect) IdentQuote() byte       { return sqltext.DoubleQuote }
func (sqliteDialect) Bool(v bool) string {
	return map[bool]string{true: sqliteTrue, false: sqliteFalse}[v]
}
func (sqliteDialect) Returning() bool                { return true }
func (sqliteDialect) AutoKeys() bool                 { return true }
func (sqliteDialect) InsertVerb(bool) string         { return sqliteInsert }
func (sqliteDialect) Lock(LockMode, LockWait) string { return noClause } // SQLite locks the whole database

func (sqliteDialect) Random() string         { return sqliteRandom }
func (sqliteDialect) Avg(b *SQL, e AnyExpr)  { fn(b, AggregateAvg.String(), e) }
func (sqliteDialect) Limit(b *SQL, l, o int) { limit(b, l, o, sqliteUnboundedLimit) }

func (sqliteDialect) OrderNulls(b *SQL, e AnyExpr, desc bool, nulls Nulls) {
	if nullsSmallest(desc, nulls) {
		orderPlain(b, e, desc)
		return
	}
	orderNulls(b, e, desc, nulls)
}
func (sqliteDialect) JSONLength(b *SQL, e AnyExpr) { fn(b, sqliteJSONArrayLength, e) }

func (sqliteDialect) OnConflict(b *SQL, ignore bool, uniqueBy, update []string) {
	onConflict(b, ignore, uniqueBy, update)
}

// sqliteTime is how SQLite stores a time: UTC text in the form its date
// functions read and write, the fraction kept when there is one. SQLite
// compares times as text, so every bound time takes this one form; the
// driver's own form (with an offset, or Go's time.String) would compare
// wrongly against rows written in SQLite's.
const sqliteTime = sqltext.TimestampLayout

// renderArg binds a time, or a value whose driver value is a time, as
// sqliteTime text.
func (sqliteDialect) renderArg(b *SQL, v any) bool {
	if valuer, ok := v.(driver.Valuer); ok {
		dv, err := valuer.Value()
		if err != nil {
			b.fail(fmt.Errorf(errFmtReadingArgument, v, err))
			return true
		}
		if _, isTime := dv.(time.Time); !isTime {
			return false
		}
		v = dv
	}
	t, ok := v.(time.Time)
	if !ok {
		return false
	}
	b.bind(t.UTC().Format(sqliteTime))
	return true
}

func (sqliteDialect) DatePart(b *SQL, part string, e AnyExpr) {
	switch part {
	case datePartDate, datePartTime:
		fn(b, part, e)
	default:
		f := map[string]string{datePartYear: sqliteYearFormat, datePartMonth: sqliteMonthFormat, datePartDay: sqliteDayFormat}[part]
		b.Write(sqliteStrftimeOpen, f, sqliteFormatEnd)
		e.build(b)
		b.Write(sqliteAsInteger)
	}
}

func (sqliteDialect) JSONExtract(b *SQL, e AnyExpr, path []string, _ JSONKind) {
	b.Write(sqliteJSONExtract)
	e.build(b)
	b.Write(sqltext.ListSeparator)
	b.Arg(jsonPath(path))
	b.Write(sqltext.CloseParen)
}

func (sqliteDialect) JSONHasKey(b *SQL, e AnyExpr, path []string) {
	nullForNull(b, e, func(b *SQL) {
		b.Write(sqliteJSONType)
		e.build(b)
		b.Write(sqltext.ListSeparator)
		b.Arg(jsonPath(path))
		b.Write(sqltext.CloseParen + sqliteIsNotNull)
	})
}

// FullText on SQLite falls back to case-insensitive LIKE on each column;
// real full text search there needs an FTS5 virtual table.
func (sqliteDialect) FullText(b *SQL, exprs []AnyExpr, term string) { likeAny(b, exprs, term) }

// Like on SQLite: LIKE ignores ASCII case there, so a case-sensitive match
// is GLOB over the pattern translated to GLOB's wildcards.
func (sqliteDialect) Like(b *SQL, e AnyExpr, pattern string, caseless, not bool) {
	e.build(b)
	b.Write(map[bool]string{true: sqliteNot, false: noClause}[not])
	if caseless {
		b.Write(sqliteLike)
		b.Arg(pattern)
		b.Write(sqliteEscapeBackslash)
		return
	}
	b.Write(sqliteGlob)
	b.Arg(globPattern(pattern))
}

// globPattern is a LIKE pattern as a GLOB pattern: % and _ become * and ?,
// and GLOB's own metacharacters match themselves.
func globPattern(pattern string) string {
	var g strings.Builder
	escaped := false
	for _, r := range pattern {
		switch {
		case escaped:
			escaped = false
			g.WriteString(globLiteral(r))
		case r == sqltext.Backslash:
			escaped = true
		case r == likeAnyRun:
			g.WriteByte(sqliteGlobAnyRun)
		case r == likeOneChar:
			g.WriteByte(sqliteGlobOneChar)
		default:
			g.WriteString(globLiteral(r))
		}
	}
	return g.String()
}

func globLiteral(r rune) string {
	if r == sqliteGlobAnyRun || r == sqliteGlobOneChar || r == sqliteGlobClassOpen {
		return string(sqliteGlobClassOpen) + string(r) + sqliteGlobClassClose
	}
	return string(r)
}

// likeAny matches term anywhere in any of exprs, ignoring case.
func likeAny(b *SQL, exprs []AnyExpr, term string) {
	b.Write(sqltext.OpenParen)
	for i, e := range exprs {
		if i > firstIndex {
			b.Write(keywordOr)
		}
		b.Dialect.Like(b, e, string(likeAnyRun)+EscapeLike(term)+string(likeAnyRun), true, false)
	}
	b.Write(sqltext.CloseParen)
}

// standardLike is LIKE / ILIKE with an explicit backslash escape
// (Postgres, DuckDB).
func standardLike(b *SQL, e AnyExpr, pattern string, caseless, not bool) {
	e.build(b)
	b.Write(map[bool]string{true: keywordNot, false: noClause}[not])
	b.Write(map[bool]string{true: keywordILike, false: keywordLike}[caseless])
	b.Arg(pattern)
	b.Write(escapeBackslash)
}

func (d sqliteDialect) Truncate(table string) []string {
	return []string{sqliteDeleteFrom + quoteIdent(d, table), sqltext.ResetSQLiteSequence + stringLiteral(d, table)}
}

func (sqliteDialect) UpdatePrefix(b *SQL, table string) {
	b.Write(sqliteUpdate)
	b.Ident(table)
	b.Write(sqliteSet)
}

func (sqliteDialect) DeletePrefix(b *SQL, table string) {
	b.Write(sqliteDeleteFrom)
	b.Ident(table)
}

func (sqliteDialect) VectorDistance(b *SQL, e AnyExpr, arg any, m VectorMetric) {
	if m != L2 {
		b.Write(sqliteUnsupportedMetric)
		e.build(b)
		b.Write(sqltext.CloseParen)
		return
	}
	component := func() {
		b.Write(sqliteVectorComponentOpen)
		b.Arg(arg)
		b.Write(sqliteVectorComponentClose)
	}
	b.Write(sqliteVectorSumOpen)
	component()
	b.Write(sqliteVectorTimes)
	component()
	b.Write(sqliteVectorFromEach)
	e.build(b)
	b.Write(sqliteVectorClose)
}

// JSONContains propagates NULL for a NULL document, like Postgres and MySQL,
// so negating it doesn't match rows without JSON.
func (sqliteDialect) JSONContains(b *SQL, e AnyExpr, v any) {
	sqliteDialect{}.JSONOverlaps(b, e, []any{v})
}

func (sqliteDialect) JSONOverlaps(b *SQL, e AnyExpr, v any) {
	nullForNull(b, e, func(b *SQL) {
		b.Write(sqliteJSONEachExists)
		e.build(b)
		b.Write(sqliteJSONEachValueIn)
		writeList(b, v)
		b.Write(sqltext.CloseParen + sqltext.CloseParen)
	})
}

// ---------------------------------------------------------------------------

const (
	postgresIdentifierLimit = 63
	pgInsert                = "INSERT"
	pgRandom                = "RANDOM()"
	pgForUpdate             = " FOR UPDATE"
	pgForShare              = " FOR SHARE"
	pgCast                  = "CAST("
	pgCastExtract           = "CAST(EXTRACT("
	pgAsInteger             = ") AS INTEGER)"
	pgArrayOpen             = "{"
	pgArrayClose            = "}"
	pgArraySeparator        = ","
	pgJSONB                 = "::jsonb"
	pgJSONBPathText         = ")::jsonb #>> "
	pgJSONBPath             = ")::jsonb #> "
	pgJSONBContainsAny      = ")::jsonb @> ANY (ARRAY["
	pgArrayCallClose        = "])"
	pgIsNotNull             = " IS NOT NULL"
	pgBigint                = "bigint"
	pgDoublePrecision       = "double precision"
	pgToTSVector            = "to_tsvector('english', "
	pgPlainToTSQuery        = ") @@ plainto_tsquery('english', "
	pgTruncate              = "TRUNCATE TABLE "
	pgRestartIdentity       = " RESTART IDENTITY CASCADE"
	pgUpdate                = "UPDATE "
	pgSet                   = " SET"
	pgDeleteFrom            = "DELETE FROM "
	pgL2                    = "<->"
	pgCosine                = "<=>"
	pgInnerProduct          = "<#>"
	pgVector                = "::vector"
	pgJSONBArrayLength      = "jsonb_array_length(("
	pgJSONBClose            = ")::jsonb)"
)

type postgresDialect struct{}

var postgresLexicon = lexicon{eStrings: true, dollarQuotes: true, nestedComments: true}

func (postgresDialect) Name() string             { return engine.Postgres }
func (postgresDialect) lexicon() lexicon         { return postgresLexicon }
func (postgresDialect) Placeholder(n int) string { return string(sqltext.Dollar) + strconv.Itoa(n) }
func (postgresDialect) IdentQuote() byte         { return sqltext.DoubleQuote }
func (postgresDialect) Bool(v bool) string       { return strings.ToUpper(strconv.FormatBool(v)) }
func (postgresDialect) Returning() bool          { return true }
func (postgresDialect) AutoKeys() bool           { return true }
func (postgresDialect) InsertVerb(bool) string   { return pgInsert }
func (postgresDialect) Random() string           { return pgRandom }
func (postgresDialect) Avg(b *SQL, e AnyExpr)    { fn(b, AggregateAvg.String(), e) }
func (postgresDialect) Limit(b *SQL, l, o int)   { limit(b, l, o, noClause) }

func (postgresDialect) OrderNulls(b *SQL, e AnyExpr, desc bool, nulls Nulls) {
	if !nullsSmallest(desc, nulls) {
		orderPlain(b, e, desc)
		return
	}
	orderNulls(b, e, desc, nulls)
}

func (postgresDialect) identifierLimit() (int, bool) { return postgresIdentifierLimit, false }

func (postgresDialect) Like(b *SQL, e AnyExpr, pattern string, caseless, not bool) {
	standardLike(b, e, pattern, caseless, not)
}

func (postgresDialect) lateralJoins() bool { return true }

func (postgresDialect) Lock(m LockMode, w LockWait) string {
	return lockClause(map[LockMode]string{ForUpdate: pgForUpdate, ForShare: pgForShare}[m], w)
}

func (postgresDialect) OnConflict(b *SQL, ignore bool, uniqueBy, update []string) {
	onConflict(b, ignore, uniqueBy, update)
}

func (postgresDialect) DatePart(b *SQL, part string, e AnyExpr) {
	switch part {
	case datePartDate, datePartTime:
		b.Write(pgCast)
		e.build(b)
		b.Write(sqltext.As, strings.ToUpper(part), sqltext.CloseParen)
	default:
		b.Write(pgCastExtract, strings.ToUpper(part), sqltext.From)
		e.build(b)
		b.Write(pgAsInteger)
	}
}

func (postgresDialect) JSONExtract(b *SQL, e AnyExpr, path []string, kind JSONKind) {
	castText(b, func(b *SQL) {
		b.Write(sqltext.OpenParen + sqltext.OpenParen)
		e.build(b)
		b.Write(pgJSONBPathText)
		b.Arg(pgArrayOpen + strings.Join(path, pgArraySeparator) + pgArrayClose)
		b.Write(sqltext.CloseParen)
	}, kind, pgBigint, pgDoublePrecision)
}

func (postgresDialect) JSONContains(b *SQL, e AnyExpr, v any) {
	postgresDialect{}.JSONOverlaps(b, e, []any{v})
}

// JSONOverlaps tests containment of each value as a one-element array, so
// strings, numbers and booleans all match by JSON equality.
func (postgresDialect) JSONOverlaps(b *SQL, e AnyExpr, v any) {
	b.Write(sqltext.OpenParen)
	e.build(b)
	b.Write(pgJSONBContainsAny)
	for i, x := range sliceOf(v) {
		if i > firstIndex {
			b.Write(sqltext.ListSeparator)
		}
		jsonArg(b, []any{x})
		b.Write(pgJSONB)
	}
	b.Write(pgArrayCallClose)
}

func (postgresDialect) JSONHasKey(b *SQL, e AnyExpr, path []string) {
	nullForNull(b, e, func(b *SQL) {
		b.Write(sqltext.OpenParen)
		e.build(b)
		b.Write(pgJSONBPath)
		b.Arg(pgArrayOpen + strings.Join(path, pgArraySeparator) + pgArrayClose)
		b.Write(pgIsNotNull)
	})
}

// FullText matches the expression index the schema grammar creates for
// FullText(...) columns, so Postgres can use it.
func (postgresDialect) FullText(b *SQL, exprs []AnyExpr, term string) {
	b.Write(sqltext.OpenParen)
	for i, e := range exprs {
		if i > firstIndex {
			b.Write(sqltext.Concat)
		}
		b.Write(pgToTSVector)
		e.build(b)
		b.Write(sqltext.CloseParen)
	}
	b.Write(pgPlainToTSQuery)
	b.Arg(term)
	b.Write(sqltext.CloseParen)
}

func (d postgresDialect) Truncate(table string) []string {
	return []string{pgTruncate + quoteIdent(d, table) + pgRestartIdentity}
}

func (postgresDialect) UpdatePrefix(b *SQL, table string) {
	b.Write(pgUpdate)
	b.Ident(table)
	b.Write(pgSet)
}

func (postgresDialect) DeletePrefix(b *SQL, table string) {
	b.Write(pgDeleteFrom)
	b.Ident(table)
}

func (postgresDialect) VectorDistance(b *SQL, e AnyExpr, arg any, m VectorMetric) {
	e.build(b)
	b.Write(sqltext.Space, map[VectorMetric]string{L2: pgL2, Cosine: pgCosine, InnerProduct: pgInnerProduct}[m], sqltext.Space)
	b.Arg(arg)
	b.Write(pgVector)
}

func (postgresDialect) JSONLength(b *SQL, e AnyExpr) {
	b.Write(pgJSONBArrayLength)
	e.build(b)
	b.Write(pgJSONBClose)
}

// ---------------------------------------------------------------------------

const (
	mysqlIdentifierLimit  = 64
	mysqlBackslashQuotes  = `'"`
	mysqlTrue             = "1"
	mysqlFalse            = "0"
	mysqlRandom           = "RAND()"
	mysqlUnboundedLimit   = "18446744073709551615"
	mysqlCast             = "CAST("
	mysqlCastDouble       = " AS DOUBLE))"
	mysqlNullsLast        = " IS NULL, "
	mysqlNullsFirst       = " IS NULL DESC, "
	mysqlAsc              = " ASC"
	mysqlDesc             = " DESC"
	mysqlLower            = "LOWER"
	mysqlNot              = " NOT"
	mysqlLike             = " LIKE "
	mysqlCastBinary       = " AS BINARY)"
	mysqlInsert           = "INSERT"
	mysqlInsertIgnore     = "INSERT IGNORE"
	mysqlForUpdate        = " FOR UPDATE"
	mysqlForShare         = " FOR SHARE"
	mysqlOnDuplicateKey   = " ON DUPLICATE KEY UPDATE "
	mysqlValuesOf         = " = VALUES("
	mysqlJSONExtract      = "JSON_UNQUOTE(JSON_EXTRACT("
	mysqlSigned           = "SIGNED"
	mysqlDouble           = "DOUBLE"
	mysqlJSONContains     = "JSON_CONTAINS("
	mysqlJSONOverlaps     = "JSON_OVERLAPS("
	mysqlJSONLength       = "JSON_LENGTH"
	mysqlJSONContainsPath = "JSON_CONTAINS_PATH("
	mysqlOnePath          = ", 'one', "
	mysqlMatch            = "MATCH ("
	mysqlAgainst          = ") AGAINST ("
	mysqlNaturalLanguage  = " IN NATURAL LANGUAGE MODE)"
	mysqlTruncate         = "TRUNCATE TABLE "
	mysqlUpdate           = "UPDATE "
	mysqlSet              = " SET"
	mysqlDeleteFrom       = "DELETE FROM "
	mysqlStringToVector   = "STRING_TO_VECTOR"
	mysqlDistance         = "DISTANCE("
	mysqlEuclidean        = "'EUCLIDEAN'"
	mysqlCosine           = "'COSINE'"
	mysqlDot              = "'DOT'"
)

type mysqlDialect struct{}

var mysqlLexicon = lexicon{
	backslashQuotes:       mysqlBackslashQuotes,
	executableComments:    true,
	dashCommentNeedsSpace: true,
	hashComments:          hashAnywhere,
}

func (mysqlDialect) Name() string           { return engine.MySQL }
func (mysqlDialect) lexicon() lexicon       { return mysqlLexicon }
func (mysqlDialect) Placeholder(int) string { return string(sqltext.Placeholder) }
func (mysqlDialect) IdentQuote() byte       { return sqltext.Backtick }
func (mysqlDialect) Bool(v bool) string {
	return map[bool]string{true: mysqlTrue, false: mysqlFalse}[v]
}
func (mysqlDialect) Returning() bool        { return false }
func (mysqlDialect) AutoKeys() bool         { return true }
func (mysqlDialect) Random() string         { return mysqlRandom }
func (mysqlDialect) Limit(b *SQL, l, o int) { limit(b, l, o, mysqlUnboundedLimit) }

func (mysqlDialect) Avg(b *SQL, e AnyExpr) {
	b.Write(AggregateAvg.String(), sqltext.OpenParen+mysqlCast)
	e.build(b)
	b.Write(mysqlCastDouble)
}

func (mysqlDialect) identifierLimit() (int, bool) { return mysqlIdentifierLimit, true }

// OrderNulls on MySQL and MariaDB, which have no NULLS FIRST / LAST:
// sorting on "e IS NULL" first puts the NULLs after every value, or
// before it in descending order.
func (mysqlDialect) OrderNulls(b *SQL, e AnyExpr, desc bool, nulls Nulls) {
	if nullsSmallest(desc, nulls) {
		orderPlain(b, e, desc)
		return
	}
	e.build(b)
	b.Write(map[bool]string{false: mysqlNullsLast, true: mysqlNullsFirst}[nulls == NullsFirst])
	e.build(b)
	b.Write(map[bool]string{false: mysqlAsc, true: mysqlDesc}[desc])
}

// Like on MySQL and MariaDB, where LIKE follows the column's collation
// (case-insensitive by default): a binary pattern makes the match
// case-sensitive, lowering both sides makes it caseless on any collation.
// Backslash is LIKE's default escape there.
func (mysqlDialect) Like(b *SQL, e AnyExpr, pattern string, caseless, not bool) {
	if caseless {
		fn(b, mysqlLower, e)
	} else {
		e.build(b)
	}
	b.Write(map[bool]string{true: mysqlNot, false: noClause}[not], mysqlLike)
	if caseless {
		b.Write(mysqlLower + sqltext.OpenParen)
		b.Arg(pattern)
		b.Write(sqltext.CloseParen)
		return
	}
	b.Write(mysqlCast)
	b.Arg(pattern)
	b.Write(mysqlCastBinary)
}

func (mysqlDialect) InsertVerb(ignore bool) string {
	if ignore {
		return mysqlInsertIgnore
	}
	return mysqlInsert
}

func (mysqlDialect) lateralJoins() bool { return true }

func (mysqlDialect) Lock(m LockMode, w LockWait) string {
	return lockClause(map[LockMode]string{ForUpdate: mysqlForUpdate, ForShare: mysqlForShare}[m], w)
}

func (mysqlDialect) OnConflict(b *SQL, ignore bool, _, update []string) {
	if ignore || len(update) == emptyLen {
		return // handled by INSERT IGNORE
	}
	b.Write(mysqlOnDuplicateKey)
	for i, c := range update {
		if i > firstIndex {
			b.Write(sqltext.ListSeparator)
		}
		b.Ident(c)
		b.Write(mysqlValuesOf)
		b.Ident(c)
		b.Write(sqltext.CloseParen)
	}
}

func (mysqlDialect) DatePart(b *SQL, part string, e AnyExpr) { fn(b, strings.ToUpper(part), e) }

func (mysqlDialect) JSONExtract(b *SQL, e AnyExpr, path []string, kind JSONKind) {
	castText(b, func(b *SQL) {
		b.Write(mysqlJSONExtract)
		e.build(b)
		b.Write(sqltext.ListSeparator)
		b.Arg(jsonPath(path))
		b.Write(sqltext.CloseParen + sqltext.CloseParen)
	}, kind, mysqlSigned, mysqlDouble)
}

func (mysqlDialect) JSONContains(b *SQL, e AnyExpr, v any) {
	b.Write(mysqlJSONContains)
	e.build(b)
	b.Write(sqltext.ListSeparator)
	jsonArg(b, v)
	b.Write(sqltext.CloseParen)
}

func (mysqlDialect) JSONOverlaps(b *SQL, e AnyExpr, v any) {
	b.Write(mysqlJSONOverlaps)
	e.build(b)
	b.Write(sqltext.ListSeparator)
	jsonArg(b, sliceOf(v))
	b.Write(sqltext.CloseParen)
}

func (mysqlDialect) JSONLength(b *SQL, e AnyExpr) { fn(b, mysqlJSONLength, e) }

func (mysqlDialect) JSONHasKey(b *SQL, e AnyExpr, path []string) {
	b.Write(mysqlJSONContainsPath)
	e.build(b)
	b.Write(mysqlOnePath)
	b.Arg(jsonPath(path))
	b.Write(sqltext.CloseParen)
}

func (mysqlDialect) FullText(b *SQL, exprs []AnyExpr, term string) {
	b.Write(mysqlMatch)
	for i, e := range exprs {
		if i > firstIndex {
			b.Write(sqltext.ListSeparator)
		}
		e.build(b)
	}
	b.Write(mysqlAgainst)
	b.Arg(term)
	b.Write(mysqlNaturalLanguage)
}

func (d mysqlDialect) Truncate(table string) []string {
	return []string{mysqlTruncate + quoteIdent(d, table)}
}

func (mysqlDialect) UpdatePrefix(b *SQL, table string) {
	b.Write(mysqlUpdate)
	b.Ident(table)
	b.Write(mysqlSet)
}

func (mysqlDialect) DeletePrefix(b *SQL, table string) {
	b.Write(mysqlDeleteFrom)
	b.Ident(table)
}

func (mysqlDialect) renderArg(b *SQL, v any) bool { return wrapVector(b, v, mysqlStringToVector) }

func (mysqlDialect) VectorDistance(b *SQL, e AnyExpr, arg any, m VectorMetric) {
	b.Write(mysqlDistance)
	e.build(b)
	b.Write(sqltext.ListSeparator)
	b.Arg(arg)
	b.Write(sqltext.ListSeparator, map[VectorMetric]string{L2: mysqlEuclidean, Cosine: mysqlCosine, InnerProduct: mysqlDot}[m], sqltext.CloseParen)
}

// ---------------------------------------------------------------------------

const (
	mariadbForUpdate         = " FOR UPDATE"
	mariadbShareMode         = " LOCK IN SHARE MODE"
	mariadbFromText          = "VEC_FromText"
	mariadbEuclidean         = "VEC_DISTANCE_EUCLIDEAN("
	mariadbCosine            = "VEC_DISTANCE_COSINE("
	mariadbUnsupportedMetric = "orm_vector_metric_unsupported("
)

// mariadbDialect is MySQL's wire protocol and most of its SQL, diverging
// where MariaDB does: shared locks, INSERT ... RETURNING and vector
// functions (MariaDB 11.7+).
type mariadbDialect struct{ mysqlDialect }

func (mariadbDialect) Name() string    { return engine.MariaDB }
func (mariadbDialect) Returning() bool { return true }

func (mariadbDialect) lateralJoins() bool { return false }

func (mariadbDialect) Lock(m LockMode, w LockWait) string {
	return lockClause(map[LockMode]string{ForUpdate: mariadbForUpdate, ForShare: mariadbShareMode}[m], w)
}

// VectorDistance uses MariaDB's VEC_DISTANCE functions, which have no
// inner-product form; that metric fails with an unknown-function error.
func (mariadbDialect) renderArg(b *SQL, v any) bool { return wrapVector(b, v, mariadbFromText) }

func (mariadbDialect) VectorDistance(b *SQL, e AnyExpr, arg any, m VectorMetric) {
	b.Write(map[VectorMetric]string{L2: mariadbEuclidean, Cosine: mariadbCosine, InnerProduct: mariadbUnsupportedMetric}[m])
	e.build(b)
	b.Write(sqltext.ListSeparator)
	b.Arg(arg)
	b.Write(sqltext.CloseParen)
}

// ---------------------------------------------------------------------------

func onConflict(b *SQL, ignore bool, uniqueBy, update []string) {
	b.Write(onConflictClause)
	if len(uniqueBy) > emptyLen {
		b.Write(conflictTargetOpen)
		for i, c := range uniqueBy {
			if i > firstIndex {
				b.Write(sqltext.ListSeparator)
			}
			b.Ident(c)
		}
		b.Write(sqltext.CloseParen)
	}
	if ignore || len(update) == emptyLen {
		b.Write(doNothing)
		return
	}
	b.Write(doUpdateSet)
	for i, c := range update {
		if i > firstIndex {
			b.Write(sqltext.ListSeparator)
		}
		b.Ident(c)
		b.Write(excludedColumn)
		b.Ident(c)
	}
}

// limit writes LIMIT/OFFSET; unbounded is the LIMIT required before a bare
// OFFSET ("" if the dialect allows OFFSET alone).
func nullsSmallest(desc bool, nulls Nulls) bool { return (nulls == NullsFirst) != desc }

func orderPlain(b *SQL, e AnyExpr, desc bool) {
	e.build(b)
	b.Write(map[bool]string{false: keywordAsc, true: keywordDesc}[desc])
}

func orderNulls(b *SQL, e AnyExpr, desc bool, nulls Nulls) {
	e.build(b)
	b.Write(map[bool]string{false: keywordAsc, true: keywordDesc}[desc], map[bool]string{false: nullsLastClause, true: nullsFirstClause}[nulls == NullsFirst])
}

func limit(b *SQL, l, o int, unbounded string) {
	switch {
	case l > noLimit:
		b.Write(keywordLimit, strconv.Itoa(l))
	case o > noOffset && unbounded != noClause:
		b.Write(keywordLimit, unbounded)
	}
	if o > noOffset {
		b.Write(keywordOffset, strconv.Itoa(o))
	}
}

func fn(b *SQL, name string, e AnyExpr) {
	b.Write(name, sqltext.OpenParen)
	e.build(b)
	b.Write(sqltext.CloseParen)
}

func quoteIdent(d Dialect, id string) string {
	var sb strings.Builder
	writeQuoted(&sb, d, id)
	return sb.String()
}

func writeQuoted(sb *strings.Builder, d Dialect, id string) {
	quote := d.IdentQuote()
	escaped := string(quote)
	if lexiconOf(d).backslashEscapes(quote) {
		escaped += string(sqltext.Backslash)
	}
	sb.Grow(len(id) + quotePairLen)
	sb.WriteByte(quote)
	for {
		i := strings.IndexAny(id, escaped)
		if i == notFound {
			break
		}
		sb.WriteString(id[:i+byteLen])
		sb.WriteByte(id[i])
		id = id[i+byteLen:]
	}
	sb.WriteString(id)
	sb.WriteByte(quote)
}

func jsonPath(path []string) string {
	return jsonPathRoot + jsonPathSeparator + strings.Join(path, jsonPathSeparator)
}

// writeList writes v (a slice or a single value) as a comma-separated list
// of bound arguments.
// JSONKind is the SQL type a JSON value is read as.
type JSONKind int

const (
	JSONText JSONKind = iota
	JSONInt
	JSONFloat
	JSONBool
)

// jsonKindOf is the JSONKind a Go type reads as.
func jsonKindOf[T any]() JSONKind {
	switch reflect.TypeFor[T]().Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return JSONInt
	case reflect.Float32, reflect.Float64:
		return JSONFloat
	case reflect.Bool:
		return JSONBool
	}
	return JSONText
}

// jsonArg binds v encoded as JSON, failing the statement when it cannot
// be encoded.
func jsonArg(b *SQL, v any) {
	enc, err := json.Marshal(v)
	if err != nil {
		b.fail(fmt.Errorf(errFmtJSONCondition, v, err))
		return
	}
	b.Arg(string(enc))
}

// nullForNull writes f, or NULL when the document e is NULL, so a negated
// JSON test excludes rows without JSON as SQL's NULL logic does.
func nullForNull(b *SQL, e AnyExpr, f frag) {
	b.Write(caseWhen)
	e.build(b)
	b.Write(thenNullElse)
	f(b)
	b.Write(caseEnd)
}

// castText writes text as kind with an SQL CAST; bools read their JSON
// spelling.
func castText(b *SQL, text frag, kind JSONKind, intType, floatType string) {
	switch kind {
	case JSONInt:
		b.Write(castOpen)
		text(b)
		b.Write(sqltext.As, intType, sqltext.CloseParen)
	case JSONFloat:
		b.Write(castOpen)
		text(b)
		b.Write(sqltext.As, floatType, sqltext.CloseParen)
	case JSONBool:
		b.Write(caseOpen)
		text(b)
		b.Write(jsonBoolCases)
	default:
		text(b)
	}
}

func writeList(b *SQL, v any) {
	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array {
		for i := range rv.Len() {
			if i > firstIndex {
				b.Write(sqltext.ListSeparator)
			}
			b.Arg(rv.Index(i).Interface())
		}
		return
	}
	b.Arg(v)
}
