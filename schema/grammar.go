package schema

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	dbengine "github.com/stubbedev/storm/internal/engine"
	"github.com/stubbedev/storm/internal/sqltext"
	"github.com/stubbedev/storm/orm"
)

// Column types understood by every grammar.
const (
	TypeString        = "string"
	TypeChar          = "char"
	TypeTinyText      = "tinyText"
	TypeText          = "text"
	TypeMediumText    = "mediumText"
	TypeLongText      = "longText"
	TypeTinyInteger   = "tinyInteger"
	TypeSmallInteger  = "smallInteger"
	TypeMediumInteger = "mediumInteger"
	TypeInteger       = "integer"
	TypeBigInteger    = "bigInteger"
	TypeBoolean       = "boolean"
	TypeDecimal       = "decimal"
	TypeFloat         = "float"
	TypeDouble        = "double"
	TypeDate          = "date"
	TypeTime          = "time"
	TypeTimeTz        = "timeTz"
	TypeDateTime      = "dateTime"
	TypeDateTimeTz    = "dateTimeTz"
	TypeTimestamp     = "timestamp"
	TypeTimestampTz   = "timestampTz"
	TypeYear          = "year"
	TypeJSON          = "json"
	TypeJSONB         = "jsonb"
	TypeBinary        = "binary"
	TypeUUID          = "uuid"
	TypeULID          = "ulid"
	TypeIPAddress     = "ipAddress"
	TypeMACAddress    = "macAddress"
	TypeEnum          = "enum"
	TypeSet           = "set"
	TypeGeometry      = "geometry"
	TypeGeography     = "geography"
	TypeVector        = "vector"
)

const (
	noTable = ""
	noValue = ""
	noSQL   = ""
)

const (
	noStartingValue = 0
	noPrecision     = 0
	noSRID          = 0
	noLimit         = 0
	noRemainder     = 0
	firstColumn     = 0
	firstTagSuffix  = 0
	sequenceStep    = 1
)

const (
	errFmtUnsupported              = "schema: %s cannot %s: %s"
	errFmtUnsupportedOnTable       = "schema: %s cannot %s on table %s: %s"
	errFmtNoGrammar                = "schema: no grammar for dialect %q"
	errMsgRebuild                  = "schema: sqlite table rebuild required"
	errFmtNoAllowedValues          = "schema: %s column %s.%s has no allowed values"
	errFmtTimePrecision            = "schema: %s column %s.%s has precision %d; fractional seconds go from 0 to 6 digits"
	errFmtTimeDefault              = "schema: the default %s of column %s.%s has more than the %d fractional second digits the column stores"
	errFmtChangeWhileCreatingTable = "schema: cannot change column %s while creating table %s"
	errFmtTwoPrimaryKeys           = "schema: table %s declares two primary keys"
	errFmtCommandWhileCreating     = "schema: cannot %s while creating table %s"
	errFmtUnknownBlueprintCommand  = "schema: unknown command %d on table %s"
	errFmtNoReferencedTable        = "schema: foreign key %s on table %s references no table; call On"
	errFmtUnknownType              = "schema: unknown column type %q for %s.%s"
	errFmtNameTooLong              = "names are at most %d %s; give it a shorter one (an index or foreign key takes one with Name or Named)"
)

const (
	opUseName               = "use the name "
	opName                  = "name "
	opFor                   = " for "
	opCreateSetColumn       = "create set column "
	opSetColumnCharset      = "set the character set of column "
	opUpdateColumn          = "update column "
	opOnEveryWrite          = " on every write"
	opMakeColumn            = "make column "
	opIdentityColumn        = " an identity column"
	opPositionColumn        = "position column "
	opInvisible             = " invisible"
	opCreateVirtualColumn   = "create virtual generated column "
	opCreateStoredColumn    = "create stored generated column "
	opChangeEngine          = "change the table engine"
	opSetEngine             = "set table engine "
	opChangeCharset         = "change the table character set or collation"
	opSetCharset            = "set the table character set or collation"
	opSetSorting            = "set a sorting key, partition key, TTL or settings"
	opChangeSorting         = "change the sorting key, partition key, TTL or settings"
	opAddAutoIncrement      = "add the auto-increment column "
	opBesidePrimaryKey      = " beside the primary key ("
	opAddAutoIncrementing   = "add auto-incrementing column "
	opChangeIdentity        = "change column "
	opIntoIdentity          = " into an identity column or restart it"
	opChangeGenerated       = "change generated column "
	opRenameIndex           = "rename index "
	opAddForeignKey         = "add foreign key "
	opToExistingTable       = " to an existing table"
	opDropForeignKey        = "drop foreign key "
	opAddPrimaryKey         = "add a primary key to an existing table"
	opDropPrimaryKey        = "drop the primary key"
	opWith                  = " with"
	opAsDeferrable          = " as deferrable"
	opUsing                 = " using "
	opOverPartOfRows        = " over part of the rows"
	opOnExpression          = " on an expression"
	whatColumn              = "column "
	whatTable               = "the table"
	reasonPlainNames        = "charset, collation and engine names are plain names"
	reasonSetMySQL          = "SET is a MySQL type; use Enum or a JSON array"
	reasonColumnCharset     = "column character sets are a MySQL feature"
	reasonOnUpdateMySQL     = "ON UPDATE CURRENT_TIMESTAMP is a MySQL feature"
	reasonIdentityPostgres  = "identity columns need Postgres; use an auto-incrementing column"
	reasonPositionMySQL     = "placing a column with First or After is a MySQL and MariaDB feature"
	reasonInvisibleMySQL    = "invisible columns are a MySQL and MariaDB feature"
	reasonInvisibleMariaDB  = "MariaDB needs an invisible column to be nullable or have a default"
	reasonPostgresStored    = "Postgres stores generated columns; use StoredAs"
	reasonDuckDBVirtual     = "DuckDB only has virtual generated columns; use VirtualAs"
	reasonCreateOnly        = "table options apply only when creating the table"
	reasonTableEngines      = "table engines exist on MySQL, MariaDB and ClickHouse"
	reasonTableCharset      = "table character sets and collations are a MySQL feature"
	reasonMergeTreeOptions  = "these are ClickHouse MergeTree table options"
	reasonDeclarationOrder  = "a new table's columns are in declaration order; First and After place columns added later"
	reasonAutoIncrementKey  = "an auto-increment column is the table's primary key"
	reasonDuckDBAddKey      = "DuckDB cannot add a primary key column to an existing table"
	reasonIdentityRawSQL    = "identity changes need raw SQL (ALTER COLUMN ... ADD GENERATED / RESTART)"
	reasonReAddColumn       = "drop and re-add the column"
	reasonRenameIndex       = "drop it and create it under the new name"
	reasonDuckDBForeignKeys = "DuckDB declares foreign keys only in CREATE TABLE"
	reasonMergeTreeKey      = "a MergeTree primary key is fixed when the table is created"
	reasonFixedPrimaryKey   = "the primary key is fixed when the table is created"
	reasonClickHouseNoFKs   = "ClickHouse has no foreign keys"
	reasonDuckDBNoDrop      = "DuckDB cannot drop constraints"
	reasonDuckDBActions     = "DuckDB foreign keys support only NO ACTION and RESTRICT"
	reasonDeferrable        = "deferrable constraints need Postgres"
	reasonNoInlineForm      = "this index kind has no inline form here"
	reasonVectorIndexes     = "vector indexes need pgvector or MariaDB 11.7+"
	reasonMariaDBDistance   = "MariaDB vector indexes measure euclidean or cosine distance, not inner product"
	reasonFullText          = "full text indexes need Postgres, MySQL or MariaDB"
	reasonSpatial           = "spatial indexes need Postgres, MySQL or MariaDB"
	reasonDuckDBIndexAlgo   = "DuckDB picks its index structure itself"
	reasonSQLiteBtree       = "SQLite indexes are always B-trees"
	reasonPartialIndexes    = "partial indexes need Postgres or SQLite"
	reasonPartialKinds      = "only plain and unique indexes can be partial"
	reasonMariaDBExpression = "MariaDB indexes columns only; index a generated column"
)

// UnsupportedError reports a schema operation the connection's engine
// cannot express. Nothing of the blueprint was executed.
type UnsupportedError struct {
	Engine    string // sqlite, postgres, mysql, mariadb, duckdb or clickhouse
	Table     string // empty for connection-wide operations
	Operation string
	Reason    string
}

func (e *UnsupportedError) Error() string {
	if e.Table == noTable {
		return fmt.Sprintf(errFmtUnsupported, e.Engine, e.Operation, e.Reason)
	}
	return fmt.Sprintf(errFmtUnsupportedOnTable, e.Engine, e.Operation, e.Table, e.Reason)
}

// engine is the database engine a grammar compiles for.
type engine string

const (
	engineSQLite     engine = dbengine.SQLite
	enginePostgres   engine = dbengine.Postgres
	engineMySQL      engine = dbengine.MySQL
	engineMariaDB    engine = dbengine.MariaDB
	engineDuckDB     engine = dbengine.DuckDB
	engineClickHouse engine = dbengine.ClickHouse
)

// errRebuild signals that SQLite needs a table rebuild for an alteration
// it cannot express with ALTER TABLE (as Laravel does).
var errRebuild = errors.New(errMsgRebuild)

// grammar compiles blueprints for one database engine.
type grammar struct {
	engine engine
	// noBackslashEscapes is MySQL's NO_BACKSLASH_ESCAPES sql_mode, read
	// from the server, under which a backslash in a literal is itself.
	noBackslashEscapes bool
}

// grammarFor maps an orm dialect name to its grammar; MariaDB is MySQL's
// grammar with MariaDB's differences.
func grammarFor(dialect string) (grammar, error) {
	switch e := engine(dialect); e {
	case engineSQLite, enginePostgres, engineMySQL, engineMariaDB, engineDuckDB, engineClickHouse:
		return grammar{engine: e}, nil
	}
	return grammar{}, fmt.Errorf(errFmtNoGrammar, dialect)
}

func (g grammar) mysqlFamily() bool { return g.engine == engineMySQL || g.engine == engineMariaDB }

// dialect is the key introspection queries are stored under; MariaDB
// shares MySQL's information_schema.
func (g grammar) dialect() engine {
	if g.engine == engineMariaDB {
		return engineMySQL
	}
	return g.engine
}

func (g grammar) unsupported(table, op, reason string) error {
	return &UnsupportedError{Engine: string(g.engine), Table: table, Operation: op, Reason: reason}
}

// pick chooses between the SQLite, Postgres (and DuckDB) and MySQL spellings.
func (g grammar) pick(sqlite, postgres, mysql string) string {
	switch {
	case g.mysqlFamily():
		return mysql
	case g.engine == enginePostgres, g.engine == engineDuckDB:
		return postgres
	}
	return sqlite
}

const escapedBacktick = "``"

var clickhouseIdentifierEscaper = strings.NewReplacer(string(sqltext.Backtick), escapedBacktick, string(sqltext.Backslash), sqltext.EscapedBackslash)

func (g grammar) quote(id string) string {
	switch {
	case g.engine == engineClickHouse:
		return string(sqltext.Backtick) + clickhouseIdentifierEscaper.Replace(id) + string(sqltext.Backtick)
	case g.mysqlFamily():
		return string(sqltext.Backtick) + strings.ReplaceAll(id, string(sqltext.Backtick), escapedBacktick) + string(sqltext.Backtick)
	}
	return string(sqltext.DoubleQuote) + strings.ReplaceAll(id, string(sqltext.DoubleQuote), sqltext.EscapedDoubleQuote) + string(sqltext.DoubleQuote)
}

func (g grammar) list(ids []string) string {
	q := make([]string, len(ids))
	for i, id := range ids {
		q[i] = g.quote(id)
	}
	return strings.Join(q, sqltext.ListSeparator)
}

func sqlCall(name string, args ...string) string {
	return name + sqltext.OpenParen + strings.Join(args, sqltext.ListSeparator) + sqltext.CloseParen
}

const listOpen = sqltext.Space + sqltext.OpenParen

// transactionalDDL reports whether DDL can be rolled back (Laravel wraps
// migrations in a transaction on such engines).
func (g grammar) transactionalDDL() bool {
	return g.engine == engineSQLite || g.engine == enginePostgres || g.engine == engineDuckDB
}

// identity reports whether a Postgres column is an identity column: asked
// for explicitly, or an auto-increment column with a starting value.
func identity(c *Column) bool {
	return c.Identity != noValue || c.IsAutoIncrement && c.StartingValue != noStartingValue
}

const sqlGeometry = "geometry"

const (
	sqliteVarchar           = "varchar"
	sqliteText              = "text"
	sqliteInteger           = "integer"
	sqliteBoolTinyint       = "tinyint(1)"
	sqliteNumeric           = "numeric"
	sqliteFloat             = "float"
	sqliteDouble            = "double"
	sqliteDate              = "date"
	sqliteTime              = "time"
	sqliteDatetime          = "datetime"
	sqliteBlob              = "blob"
	sqliteGeneratedAlwaysAs = " GENERATED ALWAYS AS ("
	sqliteCollate           = " COLLATE "
	sqlitePrimaryKeyClause  = "PRIMARY KEY"
)

const (
	pgVarchar           = "varchar"
	pgChar              = "char"
	pgDefaultVarchar    = "varchar(255)"
	pgText              = "text"
	pgSmallint          = "smallint"
	pgSmallserial       = "smallserial"
	pgInteger           = "integer"
	pgSerial            = "serial"
	pgBigint            = "bigint"
	pgBigserial         = "bigserial"
	pgBoolean           = "boolean"
	pgDecimal           = "decimal"
	pgFloat             = "float"
	pgDoublePrecision   = "double precision"
	pgDate              = "date"
	pgTime              = "time"
	pgTimestamp         = "timestamp"
	pgWithoutTimeZone   = " without time zone"
	pgWithTimeZone      = " with time zone"
	pgJSON              = "json"
	pgJSONB             = "jsonb"
	pgBytea             = "bytea"
	pgUUID              = "uuid"
	pgULIDChar          = "char(26)"
	pgInet              = "inet"
	pgMacaddr           = "macaddr"
	pgVector            = "vector"
	pgGeometry          = "geometry"
	pgGeography         = "geography"
	pgGeneratedAlwaysAs = " GENERATED ALWAYS AS ("
	pgCollate           = " COLLATE "
	pgStartWith         = "START WITH "
	pgIfExists          = "IF EXISTS "
	pgDropConstraint    = " DROP CONSTRAINT "
	pgDropDefault       = " DROP DEFAULT"
	pgAlterType         = " TYPE "
	pgUsing             = " USING "
	pgAdd               = " ADD "
	pgTo                = " TO "
	pgRenameTo          = " RENAME TO "
	pgCreate            = "CREATE "
	pgIndex             = "INDEX "
)

const (
	mysqlVarchar     = "varchar"
	mysqlChar        = "char"
	mysqlTinyText    = "tinytext"
	mysqlText        = "text"
	mysqlMediumText  = "mediumtext"
	mysqlLongText    = "longtext"
	mysqlTinyint     = "tinyint"
	mysqlSmallint    = "smallint"
	mysqlMediumint   = "mediumint"
	mysqlInt         = "int"
	mysqlBigint      = "bigint"
	mysqlBoolTinyint = "tinyint(1)"
	mysqlDecimal     = "decimal"
	mysqlFloat       = "float"
	mysqlDouble      = "double"
	mysqlDate        = "date"
	mysqlTime        = "time"
	mysqlDatetime    = "datetime"
	mysqlTimestamp   = "timestamp"
	mysqlYear        = "year"
	mysqlJSON        = "json"
	mysqlBlob        = "blob"
	mysqlUUIDChar    = "char(36)"
	mysqlULIDChar    = "char(26)"
	mysqlIPVarchar   = "varchar(45)"
	mysqlMACVarchar  = "varchar(17)"
	mysqlEnum        = "enum"
	mysqlSet         = "set"
	mysqlVector      = "vector"
	mariadbSRID      = " ref_system_id="
	mysqlSRID        = " srid "
	mysqlCollate     = " COLLATE "
	mysqlComment     = " COMMENT "
	mysqlTableEngine = " ENGINE = "
	mysqlTo          = " TO "
	mysqlIndex       = "INDEX "
	mysqlUsing       = " USING "
	mysqlCreate      = "CREATE "
)

const (
	duckdbCollate        = " COLLATE "
	duckdbDefault        = " DEFAULT "
	duckdbStartWith      = "START WITH "
	duckdbCreateSequence = "CREATE SEQUENCE IF NOT EXISTS "
	duckdbAddColumn      = " ADD COLUMN "
	duckdbAlterColumn    = " ALTER COLUMN "
	duckdbSetNotNull     = " SET NOT NULL"
	duckdbAlterType      = " TYPE "
	duckdbDropDefault    = " DROP DEFAULT"
)

func (g grammar) typeOf(c *Column) (string, error) {
	if err := checkType(c); err != nil {
		return noSQL, err
	}
	if err := g.checkTimeDefault(c); err != nil {
		return noSQL, err
	}
	switch g.engine {
	case engineDuckDB:
		return g.duckdbType(c)
	case engineClickHouse:
		return g.clickhouseType(c)
	}
	n := strconv.Itoa
	pgInt := func(base, serial string) string {
		if g.engine == enginePostgres && c.IsAutoIncrement && !c.Changed && !identity(c) {
			return serial
		}
		return base
	}
	switch c.Type {
	case TypeString:
		return g.pick(sqliteVarchar, sqlCall(pgVarchar, n(c.Length)), sqlCall(mysqlVarchar, n(c.Length))), nil
	case TypeChar:
		return g.pick(sqliteVarchar, sqlCall(pgChar, n(c.Length)), sqlCall(mysqlChar, n(c.Length))), nil
	case TypeTinyText:
		return g.pick(sqliteText, pgDefaultVarchar, mysqlTinyText), nil
	case TypeText:
		return g.pick(sqliteText, pgText, mysqlText), nil
	case TypeMediumText:
		return g.pick(sqliteText, pgText, mysqlMediumText), nil
	case TypeLongText:
		return g.pick(sqliteText, pgText, mysqlLongText), nil
	case TypeTinyInteger:
		return g.pick(sqliteInteger, pgInt(pgSmallint, pgSmallserial), mysqlTinyint), nil
	case TypeSmallInteger:
		return g.pick(sqliteInteger, pgInt(pgSmallint, pgSmallserial), mysqlSmallint), nil
	case TypeMediumInteger:
		return g.pick(sqliteInteger, pgInt(pgInteger, pgSerial), mysqlMediumint), nil
	case TypeInteger:
		return g.pick(sqliteInteger, pgInt(pgInteger, pgSerial), mysqlInt), nil
	case TypeBigInteger:
		return g.pick(sqliteInteger, pgInt(pgBigint, pgBigserial), mysqlBigint), nil
	case TypeBoolean:
		return g.pick(sqliteBoolTinyint, pgBoolean, mysqlBoolTinyint), nil
	case TypeDecimal:
		return sqlCall(g.pick(sqliteNumeric, pgDecimal, mysqlDecimal), n(c.Precision), n(c.Scale)), nil
	case TypeFloat:
		return g.pick(sqliteFloat, sqlCall(pgFloat, n(c.Precision)), sqlCall(mysqlFloat, n(c.Precision))), nil
	case TypeDouble:
		return g.pick(sqliteDouble, pgDoublePrecision, mysqlDouble), nil
	case TypeDate:
		return g.pick(sqliteDate, pgDate, mysqlDate), nil
	case TypeTime, TypeTimeTz, TypeDateTime, TypeDateTimeTz, TypeTimestamp, TypeTimestampTz:
		p, mysqlP := n(c.Precision), noSQL
		if c.Precision > noPrecision {
			mysqlP = sqltext.OpenParen + p + sqltext.CloseParen
		}
		return map[string]string{
			TypeTime:        g.pick(sqliteTime, sqlCall(pgTime, p)+pgWithoutTimeZone, mysqlTime+mysqlP),
			TypeTimeTz:      g.pick(sqliteTime, sqlCall(pgTime, p)+pgWithTimeZone, mysqlTime+mysqlP),
			TypeDateTime:    g.pick(sqliteDatetime, sqlCall(pgTimestamp, p)+pgWithoutTimeZone, mysqlDatetime+mysqlP),
			TypeDateTimeTz:  g.pick(sqliteDatetime, sqlCall(pgTimestamp, p)+pgWithTimeZone, mysqlDatetime+mysqlP),
			TypeTimestamp:   g.pick(sqliteDatetime, sqlCall(pgTimestamp, p)+pgWithoutTimeZone, mysqlTimestamp+mysqlP),
			TypeTimestampTz: g.pick(sqliteDatetime, sqlCall(pgTimestamp, p)+pgWithTimeZone, mysqlTimestamp+mysqlP),
		}[c.Type], nil
	case TypeYear:
		return g.pick(sqliteInteger, pgInteger, mysqlYear), nil
	case TypeJSON:
		return g.pick(sqliteText, pgJSON, mysqlJSON), nil
	case TypeJSONB:
		return g.pick(sqliteText, pgJSONB, mysqlJSON), nil
	case TypeBinary:
		return g.pick(sqliteBlob, pgBytea, mysqlBlob), nil
	case TypeUUID:
		return g.pick(sqliteVarchar, pgUUID, mysqlUUIDChar), nil
	case TypeULID:
		return g.pick(sqliteVarchar, pgULIDChar, mysqlULIDChar), nil
	case TypeIPAddress:
		return g.pick(sqliteVarchar, pgInet, mysqlIPVarchar), nil
	case TypeMACAddress:
		return g.pick(sqliteVarchar, pgMacaddr, mysqlMACVarchar), nil
	case TypeEnum:
		return g.pick(sqliteVarchar, pgDefaultVarchar, sqlCall(mysqlEnum, g.literals(c.Allowed))), nil
	case TypeSet:
		if g.mysqlFamily() {
			return sqlCall(mysqlSet, g.literals(c.Allowed)), nil
		}
		return noSQL, g.unsupported(c.bp.table, opCreateSetColumn+c.Name, reasonSetMySQL)
	case TypeGeometry, TypeGeography:
		return g.spatialType(c)
	case TypeVector:
		return g.pick(sqliteBlob, sqlCall(pgVector, n(c.Length)), sqlCall(mysqlVector, n(c.Length))), nil
	}
	return noSQL, g.unknownType(c)
}

func (g grammar) spatialType(c *Column) (string, error) {
	sub := cmp.Or(strings.ToLower(c.Subtype), sqlGeometry)
	srid := strconv.Itoa(c.SRID)
	switch {
	case g.engine == enginePostgres:
		kind := map[string]string{TypeGeometry: pgGeometry, TypeGeography: pgGeography}[c.Type]
		if c.SRID > noSRID {
			return sqlCall(kind, sub, srid), nil
		}
		return sqlCall(kind, sub), nil
	case c.SRID == noSRID || !g.mysqlFamily():
		return sub, nil
	case g.engine == engineMariaDB:
		return sub + mariadbSRID + srid, nil
	}
	return sub + mysqlSRID + srid, nil
}

func (g grammar) literals(vs []string) string {
	q := make([]string, len(vs))
	for i, v := range vs {
		q[i] = g.literal(v)
	}
	return strings.Join(q, sqltext.ListSeparator)
}

const (
	numericTrue   = "1"
	numericFalse  = "0"
	floatFormat   = 'g'
	shortestFloat = -1
	float32Bits   = 32
	float64Bits   = 64
)

func (g grammar) literal(v any) string {
	switch v := v.(type) {
	case Expr:
		return string(v)
	case string:
		if g.engine == engineClickHouse || g.mysqlFamily() && !g.noBackslashEscapes {
			v = strings.ReplaceAll(v, string(sqltext.Backslash), sqltext.EscapedBackslash)
		}
		return string(sqltext.SingleQuote) + strings.ReplaceAll(v, string(sqltext.SingleQuote), sqltext.EscapedSingleQuote) + string(sqltext.SingleQuote)
	case bool:
		switch g.engine {
		case enginePostgres, engineDuckDB, engineClickHouse:
			return strings.ToUpper(strconv.FormatBool(v))
		}
		return map[bool]string{true: numericTrue, false: numericFalse}[v]
	case time.Time:
		return string(sqltext.SingleQuote) + v.UTC().Format(sqltext.TimestampLayout) + string(sqltext.SingleQuote)
	case nil:
		return sqltext.Null
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return fmt.Sprint(v)
	case float32:
		return strconv.FormatFloat(float64(v), floatFormat, shortestFloat, float32Bits)
	case float64:
		return strconv.FormatFloat(v, floatFormat, shortestFloat, float64Bits)
	}
	return g.literal(fmt.Sprint(v))
}

const (
	postgresIdentifierLimit = 63
	mysqlIdentifierLimit    = 64
	unitBytes               = "bytes"
	unitCharacters          = "characters"
)

// identifierLimit is the longest name the engine keeps intact, in bytes
// or characters; zero is no limit. Postgres truncates a longer name
// (silently, so two long index names can collide); MySQL and MariaDB
// refuse one.
func (g grammar) identifierLimit() (limit int, unit string) {
	switch {
	case g.engine == enginePostgres:
		return postgresIdentifierLimit, unitBytes
	case g.mysqlFamily():
		return mysqlIdentifierLimit, unitCharacters
	}
	return noLimit, noValue
}

// checkIdentifiers refuses names longer than the engine keeps.
func (g grammar) checkIdentifiers(table string, names ...string) error {
	limit, unit := g.identifierLimit()
	if limit == noLimit {
		return nil
	}
	for _, n := range names {
		size := len(n)
		if unit == unitCharacters {
			size = utf8.RuneCountInString(n)
		}
		if size > limit {
			return g.unsupported(table, opUseName+strconv.Quote(n), fmt.Sprintf(errFmtNameTooLong, limit, unit))
		}
	}
	return nil
}

// checkBlueprintNames applies checkIdentifiers to every name a blueprint
// writes: the table, its columns, indexes, foreign keys and renames.
func (g grammar) checkBlueprintNames(bp *Blueprint) error {
	names := []string{bp.table}
	for _, c := range bp.columns {
		names = append(names, c.Name)
	}
	for _, cmd := range bp.commands {
		names = append(names, cmd.columns...)
		names = append(names, cmd.from, cmd.to)
		if cmd.index != nil {
			names = append(names, cmd.index.IndexName)
			names = append(names, cmd.index.Columns...)
		}
		if f := cmd.foreign; f != nil {
			names = append(names, f.Name, f.RefTable)
			names = append(names, f.Columns...)
			names = append(names, f.RefColumns...)
		}
	}
	return g.checkIdentifiers(bp.table, names...)
}

const namePatternExpr = `^[A-Za-z0-9_][A-Za-z0-9_.-]*$`

// namePattern is a charset, collation or engine name: written into DDL as
// is on some engines, so it may hold nothing that could end the clause.
var namePattern = regexp.MustCompile(namePatternExpr)

// checkNames refuses charset, collation or engine names that are not
// plain names.
func (g grammar) checkNames(table, what string, names ...string) error {
	for _, n := range names {
		if n != noValue && !namePattern.MatchString(n) {
			return g.unsupported(table, opName+strconv.Quote(n)+opFor+what, reasonPlainNames)
		}
	}
	return nil
}

// defaultValue renders a column's default, spelling UseCurrent the
// engine's way.
func (g grammar) defaultValue(c *Column) string {
	if _, ok := c.DefaultValue.(currentTimestamp); !ok {
		return g.literal(c.DefaultValue)
	}
	return g.currentTime(c)
}

const (
	clickhouseNow64            = "now64"
	clickhouseNow              = "now()"
	clickhouseDefaultPrecision = 3
	microsecondDigits          = 6
	nanosecondDigits           = 9
)

// currentTime is the engine's current time at c's precision: MySQL needs
// CURRENT_TIMESTAMP(p) for a column with fractional seconds.
func (g grammar) currentTime(c *Column) string {
	switch {
	case g.engine == engineClickHouse && c.Precision > noPrecision:
		return sqlCall(clickhouseNow64, strconv.Itoa(c.Precision))
	case g.engine == engineClickHouse && (c.Type == TypeTimestamp || c.Type == TypeTimestampTz):
		return sqlCall(clickhouseNow64, strconv.Itoa(clickhouseDefaultPrecision))
	case g.engine == engineClickHouse:
		return clickhouseNow
	case g.mysqlFamily() && c.Precision > noPrecision:
		return sqlCall(sqltext.CurrentTimestamp, strconv.Itoa(c.Precision))
	}
	return sqltext.CurrentTimestamp
}

// checkType rejects column definitions no engine can store.
func checkType(c *Column) error {
	if (c.Type == TypeEnum || c.Type == TypeSet) && len(c.Allowed) == emptyLen {
		return fmt.Errorf(errFmtNoAllowedValues, c.Type, c.bp.table, c.Name)
	}
	if isTime(c.Type) && (c.Precision < noPrecision || c.Precision > microsecondDigits) {
		return fmt.Errorf(errFmtTimePrecision, c.Type, c.bp.table, c.Name, c.Precision)
	}
	return nil
}

// checkTimeDefault refuses a time default with more fractional digits
// than the column stores, which the engine would round or cut away.
func (g grammar) checkTimeDefault(c *Column) error {
	at, ok := c.DefaultValue.(time.Time)
	if !ok || !isTime(c.Type) {
		return nil
	}
	digits := g.fractionalDigits(c)
	if at.Nanosecond()%int(math.Pow10(nanosecondDigits-digits)) != noRemainder {
		return fmt.Errorf(errFmtTimeDefault, at.UTC().Format(time.RFC3339Nano), c.bp.table, c.Name, digits)
	}
	return nil
}

// fractionalDigits is how many fractional second digits the engine keeps
// for time column c.
func (g grammar) fractionalDigits(c *Column) int {
	switch {
	case g.engine == engineSQLite:
		return nanosecondDigits
	case g.engine == engineDuckDB:
		return microsecondDigits
	case g.engine == engineClickHouse && (c.Type == TypeTimestamp || c.Type == TypeTimestampTz):
		return cmp.Or(c.Precision, clickhouseDefaultPrecision)
	}
	return c.Precision
}

func isTime(t string) bool {
	switch t {
	case TypeTime, TypeTimeTz, TypeDateTime, TypeDateTimeTz, TypeTimestamp, TypeTimestampTz:
		return true
	}
	return false
}

func checkName(table, column string) string {
	return table + string(sqltext.Underscore) + column + string(sqltext.Underscore) + suffixCheck
}

const (
	pgIfCheckOpen          = "IF EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = "
	pgIfCheckName          = "::regclass AND conname = "
	pgIfCheckThen          = " AND contype = 'c') THEN "
	pgEndIf                = "; END IF;"
	pgDollarTag            = "storm"
	pgDo                   = "DO "
	pgBegin                = " BEGIN "
	pgEnd                  = " END "
	keywordConstraint      = "CONSTRAINT"
	keywordCheck           = "CHECK"
	keywordUnique          = "UNIQUE"
	sqlConstraint          = keywordConstraint + sqltext.Space
	sqlCheck               = sqltext.Space + keywordCheck + listOpen
	sqlPrimaryKey          = "PRIMARY KEY"
	sqlAutoinc             = "AUTOINCREMENT"
	sqliteAutoincrementKey = sqltext.Space + sqlitePrimaryKeyClause + sqltext.Space + sqlAutoinc
	sqlNotNull             = " NOT NULL"
	sqlSetNotNull          = " SET NOT NULL"
	sqlDropNotNull         = " DROP NOT NULL"
)

// postgresIfCheck runs stmt only when table has the CHECK constraint
// name. The dollar-quote tag is chosen so that it never occurs in the body.
func (g grammar) postgresIfCheck(table, name, stmt string) string {
	body := pgIfCheckOpen + g.literal(g.quote(table)) + pgIfCheckName + g.literal(name) + pgIfCheckThen + stmt + pgEndIf
	tag := string(sqltext.Dollar) + pgDollarTag + string(sqltext.Dollar)
	for i := firstTagSuffix; strings.Contains(body, tag); i++ {
		tag = string(sqltext.Dollar) + pgDollarTag + strconv.Itoa(i) + string(sqltext.Dollar)
	}
	return pgDo + tag + pgBegin + body + pgEnd + tag
}

func (g grammar) enumCheck(table string, c *Column) string {
	return sqlConstraint + g.quote(checkName(table, c.Name)) + sqlCheck + g.quote(c.Name) + sqltext.In + g.literals(c.Allowed) + sqltext.CloseParen + sqltext.CloseParen
}

const (
	sqlUnsigned      = " unsigned"
	sqlCharacterSet  = " CHARACTER SET "
	sqlStored        = "STORED"
	sqlVirtual       = "VIRTUAL"
	sqlInvisible     = " INVISIBLE"
	sqlDefault       = " DEFAULT "
	sqlOnUpdate      = " ON UPDATE "
	sqlOnDelete      = " ON DELETE "
	sqlGenerated     = " GENERATED "
	sqlAsIdentity    = " AS IDENTITY"
	sqlAutoIncrement = " AUTO_INCREMENT"
	sqlNextval       = "nextval"
	sqlFirst         = " FIRST"
	sqlAfter         = " AFTER "
)

// column renders a full column definition.
func (g grammar) column(c *Column) (string, error) { return g.columnDef(c, true) }

// columnDef renders a column definition, without NULL / NOT NULL when
// nullability is false (DuckDB adds columns unconstrained).
func (g grammar) columnDef(c *Column, nullability bool) (string, error) {
	if g.engine == engineClickHouse {
		return g.clickhouseColumn(c)
	}
	table := c.bp.table
	typ, err := g.typeOf(c)
	if err != nil {
		return noSQL, err
	}
	if err := g.checkNames(table, whatColumn+c.Name, c.CharsetName, c.CollationName); err != nil {
		return noSQL, err
	}
	if c.CharsetName != noValue && !g.mysqlFamily() {
		return noSQL, g.unsupported(table, opSetColumnCharset+c.Name, reasonColumnCharset)
	}
	if c.OnUpdateNow && !g.mysqlFamily() {
		return noSQL, g.unsupported(table, opUpdateColumn+c.Name+opOnEveryWrite, reasonOnUpdateMySQL)
	}
	if c.Identity != noValue && g.engine != enginePostgres {
		return noSQL, g.unsupported(table, opMakeColumn+c.Name+opIdentityColumn, reasonIdentityPostgres)
	}
	if (c.IsFirst || c.AfterColumn != noValue) && !g.mysqlFamily() {
		return noSQL, g.unsupported(table, opPositionColumn+c.Name, reasonPositionMySQL)
	}
	if c.IsInvisible && !g.mysqlFamily() {
		return noSQL, g.unsupported(table, opMakeColumn+c.Name+opInvisible, reasonInvisibleMySQL)
	}
	if c.IsInvisible && g.engine == engineMariaDB && !c.IsNullable && !c.HasDefault {
		return noSQL, g.unsupported(table, opMakeColumn+c.Name+opInvisible, reasonInvisibleMariaDB)
	}
	if c.VirtualExpr != noValue && g.engine == enginePostgres {
		return noSQL, g.unsupported(table, opCreateVirtualColumn+c.Name, reasonPostgresStored)
	}
	var b strings.Builder
	w := func(s ...string) {
		for _, p := range s {
			b.WriteString(p)
		}
	}
	w(g.quote(c.Name), sqltext.Space, typ)
	switch g.engine {
	case engineMySQL, engineMariaDB:
		if c.IsUnsigned && isNumeric(c.Type) {
			w(sqlUnsigned)
		}
		if c.CharsetName != noValue {
			w(sqlCharacterSet, c.CharsetName)
		}
		if c.CollationName != noValue {
			w(mysqlCollate, g.literal(c.CollationName))
		}
	case enginePostgres:
		if c.CollationName != noValue {
			w(pgCollate, g.quote(c.CollationName))
		}
	case engineSQLite:
		if c.IsAutoIncrement {
			w(sqliteAutoincrementKey)
		}
		if c.CollationName != noValue {
			w(sqliteCollate, c.CollationName)
		}
	case engineDuckDB:
		if c.CollationName != noValue {
			w(duckdbCollate, c.CollationName)
		}
	}
	generated := c.StoredExpr != noValue || c.VirtualExpr != noValue
	if generated {
		expr, kind := c.StoredExpr, sqlStored
		if expr == noValue {
			expr, kind = c.VirtualExpr, sqlVirtual
		}
		if kind == sqlStored && g.engine == engineDuckDB {
			return noSQL, g.unsupported(table, opCreateStoredColumn+c.Name, reasonDuckDBVirtual)
		}
		w(g.pick(sqliteGeneratedAlwaysAs, pgGeneratedAlwaysAs, sqltext.As+sqltext.OpenParen), expr, sqltext.CloseParen+sqltext.Space, kind)
	} else if nullability {
		w(map[bool]string{true: sqltext.Space + sqltext.Null, false: sqlNotNull}[c.IsNullable])
	}
	if c.IsInvisible && g.mysqlFamily() {
		w(sqlInvisible)
	}
	if c.HasDefault {
		w(sqlDefault, g.defaultValue(c))
	}
	if c.OnUpdateNow {
		w(sqlOnUpdate, g.currentTime(c))
	}
	if c.Type == TypeEnum && (g.engine == enginePostgres || g.engine == engineSQLite) {
		w(sqltext.Space, g.enumCheck(table, c))
	}
	if g.engine == enginePostgres && identity(c) {
		w(sqlGenerated, cmp.Or(c.Identity, identityByDefault), sqlAsIdentity)
		if c.StartingValue != noStartingValue {
			w(listOpen+pgStartWith, strconv.Itoa(c.StartingValue), sqltext.CloseParen)
		}
	}
	if c.IsAutoIncrement && !c.Changed {
		key := sqltext.Space + sqlPrimaryKey
		if c.bp.keyedByCommand(c.Name) {
			key = noSQL
		}
		switch g.engine {
		case enginePostgres:
			w(key)
		case engineMySQL, engineMariaDB:
			w(sqlAutoIncrement, key)
		case engineDuckDB:
			w(key, duckdbDefault, sqlCall(sqlNextval, g.literal(g.quote(sequenceName(table, c.Name)))))
		}
	} else if c.IsAutoIncrement && g.mysqlFamily() {
		w(sqlAutoIncrement)
	}
	if g.mysqlFamily() {
		if c.CommentText != noValue {
			w(mysqlComment, g.literal(c.CommentText))
		}
		if c.IsFirst {
			w(sqlFirst)
		} else if c.AfterColumn != noValue {
			w(sqlAfter, g.quote(c.AfterColumn))
		}
	}
	return b.String(), nil
}

func sequenceName(table, column string) string {
	return table + string(sqltext.Underscore) + column + string(sqltext.Underscore) + suffixSequence
}

func pkeyName(table string) string { return table + string(sqltext.Underscore) + suffixPkey }

func isNumeric(t string) bool {
	switch t {
	case TypeTinyInteger, TypeSmallInteger, TypeMediumInteger, TypeInteger, TypeBigInteger, TypeDecimal, TypeFloat, TypeDouble:
		return true
	}
	return false
}

// checkTableOptions refuses table options the engine has no use for, and
// options that only apply when the table is created.
func (g grammar) checkTableOptions(bp *Blueprint, creating bool) error {
	names := []string{bp.charset, bp.collation}
	if g.mysqlFamily() {
		names = append(names, bp.engine)
	}
	if err := g.checkNames(bp.table, whatTable, names...); err != nil {
		return err
	}
	switch {
	case bp.engine != noValue && !creating:
		return g.unsupported(bp.table, opChangeEngine, reasonCreateOnly)
	case bp.engine != noValue && !g.mysqlFamily() && g.engine != engineClickHouse:
		return g.unsupported(bp.table, opSetEngine+bp.engine, reasonTableEngines)
	case (bp.charset != noValue || bp.collation != noValue) && !creating:
		return g.unsupported(bp.table, opChangeCharset, reasonCreateOnly)
	case (bp.charset != noValue || bp.collation != noValue) && !g.mysqlFamily():
		return g.unsupported(bp.table, opSetCharset, reasonTableCharset)
	case bp.sorting.declared() && g.engine != engineClickHouse:
		return g.unsupported(bp.table, opSetSorting, reasonMergeTreeOptions)
	case bp.sorting.declared() && !creating:
		return g.unsupported(bp.table, opChangeSorting, reasonCreateOnly)
	}
	return nil
}

const (
	sqlCreate          = "CREATE "
	sqlTemporary       = "TEMPORARY "
	sqlTable           = "TABLE "
	sqlIfNotExists     = "IF NOT EXISTS "
	sqlIfExists        = "IF EXISTS "
	tableCharset       = " DEFAULT CHARACTER SET = "
	tableCollate       = " COLLATE = "
	tableAutoIncrement = " AUTO_INCREMENT = "
	tableComment       = " COMMENT = "
)

func (g grammar) compileCreate(bp *Blueprint) ([]string, error) {
	g.indexForeignKeys(bp)
	if err := g.checkBlueprintNames(bp); err != nil {
		return nil, err
	}
	if err := bp.err(); err != nil {
		return nil, err
	}
	if err := g.checkTableOptions(bp, true); err != nil {
		return nil, err
	}
	var defs, after []string
	for _, c := range bp.columns {
		if c.Changed {
			return nil, fmt.Errorf(errFmtChangeWhileCreatingTable, c.Name, bp.table)
		}
		def, err := g.column(c)
		if err != nil {
			return nil, err
		}
		defs = append(defs, def)
	}
	var primary []string
	for _, cmd := range bp.commands {
		switch {
		case cmd.kind == cmdPrimary:
			if primary != nil {
				return nil, fmt.Errorf(errFmtTwoPrimaryKeys, bp.table)
			}
			primary = cmd.columns
			switch {
			case g.engine == engineClickHouse:
			case g.engine == engineSQLite && slices.ContainsFunc(bp.columns, func(c *Column) bool { return c.IsAutoIncrement && slices.Equal(cmd.columns, []string{c.Name}) }):
			case g.engine == engineSQLite:
				defs = append(defs, sqlitePrimaryKeyClause+listOpen+g.list(cmd.columns)+sqltext.CloseParen)
			default:
				defs = append(defs, sqlConstraint+g.quote(g.primaryName(bp.table, cmd.index))+sqltext.Space+sqlPrimaryKey+listOpen+g.list(cmd.columns)+sqltext.CloseParen)
			}
		case cmd.kind == cmdForeign:
			def, err := g.foreign(bp.table, cmd.foreign)
			if err != nil {
				return nil, err
			}
			defs = append(defs, def)
		case cmd.kind.createsIndex() && (g.mysqlFamily() || g.engine == engineClickHouse):
			def, err := g.inlineIndex(bp.table, cmd)
			if err != nil {
				return nil, err
			}
			defs = append(defs, def)
		case cmd.kind.createsIndex():
			s, err := g.createIndex(bp.table, cmd, bp.ifNot)
			if err != nil {
				return nil, err
			}
			after = append(after, s)
		default:
			return nil, fmt.Errorf(errFmtCommandWhileCreating, cmd.kind, bp.table)
		}
	}
	for _, c := range bp.columns {
		if c.IsFirst || c.AfterColumn != noValue {
			return nil, g.unsupported(bp.table, opPositionColumn+c.Name, reasonDeclarationOrder)
		}
	}
	if g.engine != engineClickHouse {
		for _, c := range bp.columns {
			if c.IsAutoIncrement && primary != nil && !slices.Equal(primary, []string{c.Name}) {
				return nil, g.unsupported(bp.table, opAddAutoIncrement+c.Name+opBesidePrimaryKey+strings.Join(primary, sqltext.ListSeparator)+sqltext.CloseParen,
					reasonAutoIncrementKey)
			}
		}
	}
	var head strings.Builder
	head.WriteString(sqlCreate)
	if bp.temporary {
		head.WriteString(sqlTemporary)
	}
	head.WriteString(sqlTable)
	if bp.ifNot {
		head.WriteString(sqlIfNotExists)
	}
	head.WriteString(g.quote(bp.table) + listOpen + strings.Join(defs, sqltext.ListSeparator) + sqltext.CloseParen)
	switch g.engine {
	case engineMySQL, engineMariaDB:
		if bp.engine != noValue {
			head.WriteString(mysqlTableEngine + bp.engine)
		}
		if bp.charset != noValue {
			head.WriteString(tableCharset + bp.charset)
		}
		if bp.collation != noValue {
			head.WriteString(tableCollate + g.literal(bp.collation))
		}
		for _, c := range bp.columns {
			if c.IsAutoIncrement && c.StartingValue != noStartingValue {
				head.WriteString(tableAutoIncrement + strconv.Itoa(c.StartingValue))
			}
		}
		if bp.comment != noValue {
			head.WriteString(tableComment + g.literal(bp.comment))
		}
	case engineClickHouse:
		storage, err := g.clickhouseStorage(bp, primary)
		if err != nil {
			return nil, err
		}
		head.WriteString(storage)
	}
	var stmts []string
	if g.engine == engineDuckDB {
		stmts = g.duckdbSequences(bp)
	}
	stmts = append(stmts, head.String())
	stmts = append(stmts, after...)
	if g.engine == engineSQLite {
		stmts = append(stmts, g.sqliteStartingValues(bp)...)
	}
	return append(stmts, g.comments(bp)...), nil
}

func (g grammar) primaryName(table string, idx *Index) string {
	if g.engine == enginePostgres && (idx == nil || idx.IndexName == indexName(table, suffixPrimary, idx.Columns)) {
		return pkeyName(table)
	}
	return idx.IndexName
}

const (
	sqliteSequenceInsert  = sqltext.InsertInto + "sqlite_sequence (name, seq) SELECT "
	sqliteSequenceMissing = " WHERE NOT EXISTS (SELECT 1 FROM sqlite_sequence WHERE name = "
)

// sqliteStartingValues seeds sqlite_sequence for From(n), once: running
// CreateIfNotExists again leaves an existing sequence alone.
func (g grammar) sqliteStartingValues(bp *Blueprint) []string {
	var stmts []string
	for _, c := range bp.columns {
		if c.IsAutoIncrement && c.StartingValue != noStartingValue {
			name := g.literal(bp.table)
			stmts = append(stmts, sqliteSequenceInsert+name+sqltext.ListSeparator+strconv.Itoa(c.StartingValue-sequenceStep)+
				sqliteSequenceMissing+name+sqltext.CloseParen)
		}
	}
	return stmts
}

// duckdbSequences creates the sequences DuckDB auto-increment columns draw
// from; DuckDB has no serial types.
func (g grammar) duckdbSequences(bp *Blueprint) []string {
	var stmts []string
	for _, c := range bp.columns {
		if !c.IsAutoIncrement {
			continue
		}
		s := duckdbCreateSequence + g.quote(sequenceName(bp.table, c.Name))
		if c.StartingValue != noStartingValue {
			s += sqltext.Space + duckdbStartWith + strconv.Itoa(c.StartingValue)
		}
		stmts = append(stmts, s)
	}
	return stmts
}

// compileAlter compiles Schema::table(). On SQLite it returns errRebuild
// when an operation needs the table to be rebuilt.
func (g grammar) compileAlter(bp *Blueprint) ([]string, error) {
	drops, rest, err := g.compileAlterPhases(bp)
	return append(drops, rest...), err
}

const clickhouseModifyComment = " MODIFY COMMENT "

// compileAlterPhases compiles an alteration as the index and constraint
// drops, then everything else.
func (g grammar) compileAlterPhases(bp *Blueprint) (drops, stmts []string, err error) {
	g.indexForeignKeys(bp)
	if err := g.checkBlueprintNames(bp); err != nil {
		return nil, nil, err
	}
	if err := bp.err(); err != nil {
		return nil, nil, err
	}
	if err := g.checkTableOptions(bp, false); err != nil {
		return nil, nil, err
	}
	dropCmds, rest := splitDrops(bp.commands)
	for _, cmd := range dropCmds {
		s, err := g.alterCommand(bp.table, cmd)
		if err != nil {
			return nil, nil, err
		}
		drops = append(drops, s...)
	}
	for _, c := range bp.columns {
		alter := g.addColumn
		if c.Changed {
			alter = g.changeColumn
		}
		s, err := alter(c)
		if err != nil {
			return nil, nil, err
		}
		stmts = append(stmts, s...)
	}
	for _, cmd := range rest {
		s, err := g.alterCommand(bp.table, cmd)
		if err != nil {
			return nil, nil, err
		}
		stmts = append(stmts, s...)
	}
	t := g.quote(bp.table)
	if bp.comment != noValue {
		switch g.engine {
		case engineMySQL, engineMariaDB:
			stmts = append(stmts, sqltext.AlterTable+t+tableComment+g.literal(bp.comment))
		case engineClickHouse:
			stmts = append(stmts, sqltext.AlterTable+t+clickhouseModifyComment+g.literal(bp.comment))
		}
	}
	if g.mysqlFamily() {
		for _, c := range bp.columns {
			if c.IsAutoIncrement && c.StartingValue != noStartingValue {
				stmts = append(stmts, sqltext.AlterTable+t+tableAutoIncrement+strconv.Itoa(c.StartingValue))
			}
		}
	}
	return drops, append(stmts, g.comments(bp)...), nil
}

// splitDrops separates an alteration's index, foreign key and primary key
// drops, which run before any column changes: an index or constraint must
// go before the columns it covers change or go (DuckDB refuses to drop any
// column an index after it depends on, MySQL to modify a constrained
// column).
func splitDrops(cmds []*command) (drops, rest []*command) {
	for _, cmd := range cmds {
		switch cmd.kind {
		case cmdDropIndex, cmdDropForeign, cmdDropPrimary:
			drops = append(drops, cmd)
		default:
			rest = append(rest, cmd)
		}
	}
	return drops, rest
}

const (
	sqlAddColumn         = " ADD COLUMN "
	sqlAlterColumn       = " ALTER COLUMN "
	sqlModify            = " MODIFY "
	sqlModifyColumn      = " MODIFY COLUMN "
	sqlSetDefault        = " SET DEFAULT "
	pgCast               = "::"
	sqlAdd               = " ADD "
	sqlAddConstraint     = " ADD CONSTRAINT "
	sqlDropColumn        = " DROP COLUMN "
	sqlRenameColumn      = " RENAME COLUMN "
	sqlRenameConstraint  = " RENAME CONSTRAINT "
	sqlRenameIndex       = " RENAME INDEX "
	sqlRenameTo          = " RENAME TO "
	sqlTo                = " TO "
	sqlAlterIndex        = "ALTER INDEX "
	sqlDropIndex         = "DROP INDEX "
	sqlDropForeignKey    = " DROP FOREIGN KEY "
	sqlDropPrimaryKey    = " DROP " + sqlPrimaryKey
	sqlDropTable         = "DROP TABLE "
	sqlRenameTable       = "RENAME TABLE "
	sqlCommentOnTable    = "COMMENT ON TABLE "
	sqlCommentOnColumn   = "COMMENT ON COLUMN "
	sqlIs                = " IS "
	sqlForeignKey        = " FOREIGN KEY"
	sqlReferences        = " REFERENCES "
	sqlDeferrable        = " DEFERRABLE"
	sqlInitiallyDeferred = " INITIALLY DEFERRED"
)

func (g grammar) addColumn(c *Column) ([]string, error) {
	t := g.quote(c.bp.table)
	if g.engine != engineDuckDB {
		def, err := g.column(c)
		return []string{sqltext.AlterTable + t + sqlAddColumn + def}, err
	}
	if c.IsAutoIncrement {
		return nil, g.unsupported(c.bp.table, opAddAutoIncrementing+c.Name, reasonDuckDBAddKey)
	}
	def, err := g.columnDef(c, false)
	if err != nil {
		return nil, err
	}
	stmts := []string{sqltext.AlterTable + t + duckdbAddColumn + def}
	if !c.IsNullable && c.StoredExpr == noValue && c.VirtualExpr == noValue {
		stmts = append(stmts, sqltext.AlterTable+t+duckdbAlterColumn+g.quote(c.Name)+duckdbSetNotNull)
	}
	return stmts, nil
}

func (g grammar) changeColumn(c *Column) ([]string, error) {
	table := c.bp.table
	t := g.quote(table)
	switch g.engine {
	case engineSQLite:
		return nil, errRebuild
	case engineMySQL, engineMariaDB:
		def, err := g.column(c)
		return []string{sqltext.AlterTable + t + sqlModify + def}, err
	case engineClickHouse:
		def, err := g.column(c)
		return []string{sqltext.AlterTable + t + sqlModifyColumn + def}, err
	}
	if identity(c) {
		return nil, g.unsupported(table, opChangeIdentity+c.Name+opIntoIdentity, reasonIdentityRawSQL)
	}
	if c.StoredExpr != noValue || c.VirtualExpr != noValue {
		return nil, g.unsupported(table, opChangeGenerated+c.Name, reasonReAddColumn)
	}
	typ, err := g.typeOf(c)
	if err != nil {
		return nil, err
	}
	col := sqltext.AlterTable + t + sqlAlterColumn + g.quote(c.Name)
	var stmts []string
	switch g.engine {
	case enginePostgres:
		if !c.IsAutoIncrement {
			stmts = append(stmts, sqltext.AlterTable+t+pgDropConstraint+pgIfExists+g.quote(checkName(table, c.Name)), col+pgDropDefault)
		}
		using := col + pgAlterType + typ
		if c.CollationName != noValue {
			using += pgCollate + g.quote(c.CollationName)
		}
		stmts = append(stmts, using+pgUsing+g.quote(c.Name)+pgCast+typ)
	case engineDuckDB:
		if c.CollationName != noValue {
			typ += duckdbCollate + c.CollationName
		}
		stmts = append(stmts, col+duckdbAlterType+typ)
	}
	stmts = append(stmts, col+map[bool]string{true: sqlDropNotNull, false: sqlSetNotNull}[c.IsNullable])
	switch {
	case c.IsAutoIncrement:
	case c.HasDefault:
		stmts = append(stmts, col+sqlSetDefault+g.defaultValue(c))
	case g.engine == engineDuckDB:
		stmts = append(stmts, col+duckdbDropDefault)
	}
	if c.Type == TypeEnum && g.engine == enginePostgres {
		stmts = append(stmts, sqltext.AlterTable+t+pgAdd+g.enumCheck(table, c))
	}
	return stmts, nil
}

func (g grammar) alterCommand(table string, cmd *command) ([]string, error) {
	t := g.quote(table)
	one := func(s string) ([]string, error) { return []string{s}, nil }
	switch cmd.kind {
	case cmdUnique, cmdIndex, cmdFullText, cmdSpatial, cmdHnsw:
		s, err := g.createIndex(table, cmd, false)
		if err != nil {
			return nil, err
		}
		return one(s)
	case cmdDropColumn:
		stmts := make([]string, len(cmd.columns))
		for i, c := range cmd.columns {
			stmts[i] = sqltext.AlterTable + t + sqlDropColumn + g.quote(c)
		}
		return stmts, nil
	case cmdRenameColumn:
		rename := sqltext.AlterTable + t + sqlRenameColumn + g.quote(cmd.from) + sqlTo + g.quote(cmd.to)
		if g.engine != enginePostgres {
			return one(rename)
		}
		from := checkName(table, cmd.from)
		return []string{rename, g.postgresIfCheck(table, from, sqltext.AlterTable+t+sqlRenameConstraint+g.quote(from)+pgTo+g.quote(checkName(table, cmd.to)))}, nil
	case cmdRenameIndex:
		switch g.engine {
		case engineMySQL, engineMariaDB:
			return one(sqltext.AlterTable + t + sqlRenameIndex + g.quote(cmd.from) + mysqlTo + g.quote(cmd.to))
		case enginePostgres:
			return one(sqlAlterIndex + g.quote(cmd.from) + pgRenameTo + g.quote(cmd.to))
		case engineSQLite:
			return nil, errRebuild
		}
		return nil, g.unsupported(table, opRenameIndex+cmd.from, reasonRenameIndex)
	case cmdDropIndex:
		if g.mysqlFamily() || g.engine == engineClickHouse {
			return one(sqltext.AlterTable + t + sqltext.Space + sqlDropIndex + g.quote(cmd.index.IndexName))
		}
		return one(sqlDropIndex + g.quote(cmd.index.IndexName))
	case cmdForeign:
		switch g.engine {
		case engineSQLite:
			return nil, errRebuild
		case engineDuckDB:
			return nil, g.unsupported(table, opAddForeignKey+cmd.foreign.Name+opToExistingTable, reasonDuckDBForeignKeys)
		}
		def, err := g.foreign(table, cmd.foreign)
		if err != nil {
			return nil, err
		}
		return one(sqltext.AlterTable + t + sqlAdd + def)
	case cmdDropForeign:
		switch g.engine {
		case engineSQLite:
			return nil, errRebuild
		case engineMySQL, engineMariaDB:
			return one(sqltext.AlterTable + t + sqlDropForeignKey + g.quote(cmd.index.IndexName))
		case enginePostgres:
			return one(sqltext.AlterTable + t + pgDropConstraint + g.quote(cmd.index.IndexName))
		}
		return nil, g.unsupported(table, opDropForeignKey+cmd.index.IndexName, g.noForeignKeyChanges())
	case cmdPrimary:
		switch g.engine {
		case engineSQLite:
			return nil, errRebuild
		case engineClickHouse:
			return nil, g.unsupported(table, opAddPrimaryKey, reasonMergeTreeKey)
		}
		return one(sqltext.AlterTable + t + sqlAddConstraint + g.quote(g.primaryName(table, cmd.index)) + sqltext.Space + sqlPrimaryKey + listOpen + g.list(cmd.columns) + sqltext.CloseParen)
	case cmdDropPrimary:
		switch g.engine {
		case engineSQLite:
			return nil, errRebuild
		case engineMySQL, engineMariaDB:
			return one(sqltext.AlterTable + t + sqlDropPrimaryKey)
		case enginePostgres:
			return one(sqltext.AlterTable + t + pgDropConstraint + g.quote(pkeyName(table)))
		}
		return nil, g.unsupported(table, opDropPrimaryKey, reasonFixedPrimaryKey)
	}
	return nil, fmt.Errorf(errFmtUnknownBlueprintCommand, cmd.kind, table)
}

func (g grammar) noForeignKeyChanges() string {
	if g.engine == engineClickHouse {
		return reasonClickHouseNoFKs
	}
	return reasonDuckDBNoDrop
}

// duckdbForeignActions are the referential actions DuckDB enforces.
var duckdbForeignActions = []string{noValue, actionNoAction, actionRestrict}

func (g grammar) foreign(table string, f *Foreign) (string, error) {
	op := opAddForeignKey + f.Name
	switch {
	case g.engine == engineClickHouse:
		return noSQL, g.unsupported(table, op, reasonClickHouseNoFKs)
	case g.engine == engineDuckDB && (!slices.Contains(duckdbForeignActions, f.OnDel) || !slices.Contains(duckdbForeignActions, f.OnUpd)):
		return noSQL, g.unsupported(table, op+opWith+sqlOnDelete+cmp.Or(f.OnDel, actionNoAction)+sqlOnUpdate+cmp.Or(f.OnUpd, actionNoAction),
			reasonDuckDBActions)
	case f.Defer && g.engine != enginePostgres:
		return noSQL, g.unsupported(table, op+opAsDeferrable, reasonDeferrable)
	case f.RefTable == noValue:
		return noSQL, fmt.Errorf(errFmtNoReferencedTable, f.Name, table)
	}
	refCols := f.RefColumns
	if len(refCols) == emptyLen {
		refCols = []string{orm.DefaultKey}
	}
	s := sqlConstraint + g.quote(f.Name) + sqlForeignKey + listOpen + g.list(f.Columns) + sqltext.CloseParen + sqlReferences +
		g.quote(f.RefTable) + listOpen + g.list(refCols) + sqltext.CloseParen
	if f.OnDel != noValue {
		s += sqlOnDelete + strings.ToUpper(f.OnDel)
	}
	if f.OnUpd != noValue {
		s += sqlOnUpdate + strings.ToUpper(f.OnUpd)
	}
	if f.Defer {
		s += sqlDeferrable
		if f.InitDefer {
			s += sqlInitiallyDeferred
		}
	}
	return s, nil
}

const (
	sqlUniqueKey     = "UNIQUE KEY "
	sqlUnique        = keywordUnique + sqltext.Space
	sqlIndex         = "INDEX "
	sqlFullTextIndex = "FULLTEXT INDEX "
	sqlSpatialIndex  = "SPATIAL INDEX "
	sqlVectorIndex   = "VECTOR INDEX "
	sqlDistance      = " DISTANCE="
)

// inlineIndex renders an index inside CREATE TABLE, which keeps MySQL and
// ClickHouse table creation a single statement (and CreateIfNotExists
// idempotent).
func (g grammar) inlineIndex(table string, cmd *command) (string, error) {
	if err := g.checkIndexForm(table, cmd); err != nil {
		return noSQL, err
	}
	if g.engine == engineClickHouse {
		return g.clickhouseIndex(table, cmd)
	}
	name, cols := g.quote(cmd.index.IndexName), g.indexTarget(cmd)
	switch cmd.kind {
	case cmdUnique:
		return sqlUniqueKey + name + cols + g.mysqlAlgorithm(cmd.index), nil
	case cmdIndex:
		return mysqlIndex + name + cols + g.mysqlAlgorithm(cmd.index), nil
	case cmdFullText:
		return sqlFullTextIndex + name + cols, nil
	case cmdSpatial:
		return sqlSpatialIndex + name + cols, nil
	case cmdHnsw:
		distance, err := g.mariadbDistance(table, cmd)
		if err != nil {
			return noSQL, err
		}
		return sqlVectorIndex + name + cols + sqlDistance + distance, nil
	}
	return noSQL, g.unsupported(table, cmd.kind.String()+sqltext.Space+cmd.index.IndexName, reasonNoInlineForm)
}

const (
	mariadbEuclidean = "euclidean"
	mariadbCosine    = "cosine"
)

// mariadbDistance is the DISTANCE option of a MariaDB vector index for the
// metric an HnswIndex declares; MariaDB has no inner-product distance.
func (g grammar) mariadbDistance(table string, cmd *command) (string, error) {
	op := cmd.kind.String() + sqltext.Space + cmd.index.IndexName
	if g.engine != engineMariaDB {
		return noSQL, g.unsupported(table, op, reasonVectorIndexes)
	}
	distance, ok := map[string]string{opClassL2: mariadbEuclidean, opClassCosine: mariadbCosine, noValue: mariadbEuclidean}[cmd.index.VectorOp]
	if !ok {
		return noSQL, g.unsupported(table, op, reasonMariaDBDistance)
	}
	return distance, nil
}

func (g grammar) mysqlAlgorithm(idx *Index) string {
	if idx.Algo == noValue {
		return noSQL
	}
	return mysqlUsing + strings.ToUpper(idx.Algo)
}

// indexForeignKeys adds an index on the columns of every foreign key bp
// declares that no index of bp leads with, on the engines that do not
// index a foreign key's columns themselves (Postgres, SQLite): without one,
// loading a parent's children, or deleting a parent, reads the child table
// in full. MySQL and MariaDB create that index on their own. It runs once
// per blueprint; the indexes it adds count as covering on a second run.
func (g grammar) indexForeignKeys(bp *Blueprint) {
	if g.engine != enginePostgres && g.engine != engineSQLite {
		return
	}
	for _, fk := range slices.Clone(bp.commands) {
		if fk.kind != cmdForeign {
			continue
		}
		cols := fk.foreign.Columns
		covered := slices.ContainsFunc(bp.commands, func(c *command) bool {
			return (c.kind == cmdPrimary || c.kind.createsIndex()) && len(c.columns) >= len(cols) && slices.Equal(c.columns[:len(cols)], cols)
		})
		if !covered {
			bp.commands = append(bp.commands, &command{
				kind: cmdIndex, columns: cols, implied: true,
				index: &Index{IndexName: indexName(bp.table, suffixIndex, cols), Columns: cols},
			})
		}
	}
}

const (
	defaultTextSearchLanguage = "english"
	pgToTsvector              = "to_tsvector"
	pgGin                     = "gin"
	pgGist                    = "gist"
	btreeAlgorithm            = "btree"
)

func (g grammar) createIndex(table string, cmd *command, ifNot bool) (string, error) {
	idx := cmd.index
	if g.engine == engineClickHouse {
		def, err := g.clickhouseIndex(table, cmd)
		return sqltext.AlterTable + g.quote(table) + clickhouseAdd + def, err
	}
	if err := g.checkIndexForm(table, cmd); err != nil {
		return noSQL, err
	}
	exists := noSQL
	if (ifNot || cmd.implied) && !g.mysqlFamily() {
		exists = sqlIfNotExists
	}
	name, on := exists+g.quote(idx.IndexName), sqltext.On+g.quote(table)
	cols := g.indexTarget(cmd)
	op := cmd.kind.String() + sqltext.Space + idx.IndexName
	switch cmd.kind {
	case cmdFullText:
		switch g.engine {
		case engineMySQL, engineMariaDB:
			return mysqlCreate + sqlFullTextIndex + name + on + cols, nil
		case enginePostgres:
			lang := cmp.Or(idx.Lang, defaultTextSearchLanguage)
			parts := make([]string, len(cmd.columns))
			for i, c := range cmd.columns {
				parts[i] = sqlCall(pgToTsvector, g.literal(lang), g.quote(c))
			}
			return pgCreate + pgIndex + name + on + pgUsing + pgGin + listOpen + sqltext.OpenParen + strings.Join(parts, sqltext.Concat) + sqltext.CloseParen + sqltext.CloseParen, nil
		}
		return noSQL, g.unsupported(table, op, reasonFullText)
	case cmdSpatial:
		switch g.engine {
		case engineMySQL, engineMariaDB:
			return mysqlCreate + sqlSpatialIndex + name + on + cols, nil
		case enginePostgres:
			return pgCreate + pgIndex + name + on + pgUsing + pgGist + cols, nil
		}
		return noSQL, g.unsupported(table, op, reasonSpatial)
	case cmdHnsw:
		if g.engine == engineMariaDB {
			distance, err := g.mariadbDistance(table, cmd)
			if err != nil {
				return noSQL, err
			}
			return mysqlCreate + sqlVectorIndex + name + on + cols + sqlDistance + distance, nil
		}
		if g.engine != enginePostgres {
			return noSQL, g.unsupported(table, op, reasonVectorIndexes)
		}
		return pgCreate + pgIndex + name + on + pgUsing + algoHnsw + listOpen + g.quote(cmd.columns[firstColumn]) + sqltext.Space + cmp.Or(idx.VectorOp, opClassL2) + sqltext.CloseParen, nil
	}
	unique := map[bool]string{true: sqlUnique, false: noSQL}[cmd.kind == cmdUnique]
	s := sqlCreate + unique + sqlIndex + name + on
	where := noSQL
	if idx.Predicate != noValue {
		where = sqltext.Where + idx.Predicate
	}
	switch {
	case idx.Algo == noValue:
		return s + cols + where, nil
	case g.engine == enginePostgres:
		return s + pgUsing + idx.Algo + cols + where, nil
	case g.engine == engineDuckDB:
		return noSQL, g.unsupported(table, op+opUsing+idx.Algo, reasonDuckDBIndexAlgo)
	case g.mysqlFamily():
		return s + cols + g.mysqlAlgorithm(idx), nil
	case strings.EqualFold(idx.Algo, btreeAlgorithm):
		return s + cols, nil
	}
	return noSQL, g.unsupported(table, op+opUsing+idx.Algo, reasonSQLiteBtree)
}

// indexTarget is the parenthesised column list, or the expression of a
// RawIndex.
func (g grammar) indexTarget(cmd *command) string {
	if cmd.index.Expression != noValue {
		return listOpen + sqltext.OpenParen + cmd.index.Expression + sqltext.CloseParen + sqltext.CloseParen
	}
	return listOpen + g.list(cmd.columns) + sqltext.CloseParen
}

// checkIndexForm refuses partial and expression indexes where the engine
// has none.
func (g grammar) checkIndexForm(table string, cmd *command) error {
	op := cmd.kind.String() + sqltext.Space + cmd.index.IndexName
	if cmd.index.Predicate != noValue {
		if g.engine != enginePostgres && g.engine != engineSQLite {
			return g.unsupported(table, op+opOverPartOfRows, reasonPartialIndexes)
		}
		if cmd.kind != cmdIndex && cmd.kind != cmdUnique {
			return g.unsupported(table, op+opOverPartOfRows, reasonPartialKinds)
		}
	}
	if cmd.index.Expression != noValue && g.engine == engineMariaDB {
		return g.unsupported(table, op+opOnExpression, reasonMariaDBExpression)
	}
	return nil
}

func (g grammar) comments(bp *Blueprint) []string {
	if g.engine != enginePostgres && g.engine != engineDuckDB {
		return nil
	}
	var stmts []string
	if bp.comment != noValue {
		stmts = append(stmts, sqlCommentOnTable+g.quote(bp.table)+sqlIs+g.literal(bp.comment))
	}
	for _, c := range bp.columns {
		if c.CommentText != noValue {
			stmts = append(stmts, sqlCommentOnColumn+g.quote(bp.table)+sqltext.QualifierSeparator+g.quote(c.Name)+sqlIs+g.literal(c.CommentText))
		}
	}
	return stmts
}

func (g grammar) drop(table string, ifExists bool) string {
	s := sqlDropTable
	if ifExists {
		s += sqlIfExists
	}
	return s + g.quote(table)
}

func (g grammar) rename(from, to string) string {
	if g.mysqlFamily() || g.engine == engineClickHouse {
		return sqlRenameTable + g.quote(from) + sqlTo + g.quote(to)
	}
	return sqltext.AlterTable + g.quote(from) + sqlRenameTo + g.quote(to)
}

const (
	sqlitePragmaForeignKeys = "PRAGMA foreign_keys = "
	mysqlForeignKeyChecks   = "SET FOREIGN_KEY_CHECKS = "
	pragmaOn                = "ON"
	pragmaOff               = "OFF"
)

// foreignKeyChecks is the session statement toggling constraint
// enforcement on SQLite and MySQL.
func (g grammar) foreignKeyChecks(on bool) string {
	if g.engine == engineSQLite {
		return sqlitePragmaForeignKeys + map[bool]string{true: pragmaOn, false: pragmaOff}[on]
	}
	return mysqlForeignKeyChecks + map[bool]string{true: numericTrue, false: numericFalse}[on]
}

func (g grammar) unknownType(c *Column) error {
	return fmt.Errorf(errFmtUnknownType, c.Type, c.bp.table, c.Name)
}
