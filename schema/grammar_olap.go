package schema

import (
	"cmp"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/stubbedev/storm/internal/sqltext"
)

const settingNameExpr = `^[A-Za-z_][A-Za-z0-9_]*$`

var settingName = regexp.MustCompile(settingNameExpr)

const (
	duckdbUnsignedPrefix = "u"
	duckdbVarchar        = "varchar"
	duckdbChar           = "char"
	duckdbText           = "text"
	duckdbTinyint        = "tinyint"
	duckdbSmallint       = "smallint"
	duckdbInteger        = "integer"
	duckdbBigint         = "bigint"
	duckdbBoolean        = "boolean"
	duckdbDecimal        = "decimal"
	duckdbReal           = "real"
	duckdbDouble         = "double"
	duckdbFloat          = "float"
	duckdbDate           = "date"
	duckdbTime           = "time"
	duckdbTimeTz         = "timetz"
	duckdbTimestamp      = "timestamp"
	duckdbTimestampTz    = "timestamptz"
	duckdbJSON           = "json"
	duckdbBlob           = "blob"
	duckdbUUID           = "uuid"
	duckdbDefaultVarchar = "varchar(255)"
	duckdbEnum           = "enum"
	duckdbGeometry       = "geometry"
	reasonSetDuckDB      = "SET is a MySQL type; use Enum or a list column"
)

// duckdbType maps blueprint types to DuckDB's SQL. DuckDB is
// Postgres-flavoured: same INTEGER/BIGINT/VARCHAR/TIMESTAMP vocabulary, but
// no serial types (auto-increment columns draw from sequences), native
// ENUM types, a JSON type, and FLOAT[N] arrays for vectors.
func (g grammar) duckdbType(c *Column) (string, error) {
	n := strconv.Itoa
	switch c.Type {
	case TypeString:
		return sqlCall(duckdbVarchar, n(c.Length)), nil
	case TypeChar:
		return sqlCall(duckdbChar, n(c.Length)), nil
	case TypeTinyText, TypeText, TypeMediumText, TypeLongText:
		return duckdbText, nil
	case TypeTinyInteger, TypeSmallInteger, TypeMediumInteger, TypeInteger, TypeBigInteger:
		unsigned := map[bool]string{true: duckdbUnsignedPrefix, false: noSQL}[c.IsUnsigned]
		return unsigned + map[string]string{
			TypeTinyInteger: duckdbTinyint, TypeSmallInteger: duckdbSmallint, TypeMediumInteger: duckdbInteger,
			TypeInteger: duckdbInteger, TypeBigInteger: duckdbBigint,
		}[c.Type], nil
	case TypeBoolean:
		return duckdbBoolean, nil
	case TypeDecimal:
		return sqlCall(duckdbDecimal, n(c.Precision), n(c.Scale)), nil
	case TypeFloat:
		return floatType(c, duckdbReal, duckdbDouble), nil
	case TypeDouble:
		return duckdbDouble, nil
	case TypeDate:
		return duckdbDate, nil
	case TypeTime:
		return duckdbTime, nil
	case TypeTimeTz:
		return duckdbTimeTz, nil
	case TypeDateTime, TypeTimestamp:
		return duckdbTimestamp, nil
	case TypeDateTimeTz, TypeTimestampTz:
		return duckdbTimestampTz, nil
	case TypeYear:
		return duckdbInteger, nil
	case TypeJSON, TypeJSONB:
		return duckdbJSON, nil
	case TypeBinary:
		return duckdbBlob, nil
	case TypeUUID:
		return duckdbUUID, nil
	case TypeULID, TypeIPAddress, TypeMACAddress:
		return duckdbDefaultVarchar, nil
	case TypeEnum:
		return sqlCall(duckdbEnum, g.literals(c.Allowed)), nil
	case TypeSet:
		return noSQL, g.unsupported(c.bp.table, opCreateSetColumn+c.Name, reasonSetDuckDB)
	case TypeGeometry, TypeGeography:
		return duckdbGeometry, nil
	case TypeVector:
		return duckdbFloat + string(sqltext.OpenBracket) + n(c.Length) + string(sqltext.CloseBracket), nil
	}
	return noSQL, g.unknownType(c)
}

const singlePrecisionMaxBits = 24

// floatType picks single precision for Float(n) with n <= 24, as SQL's
// FLOAT(p) does.
func floatType(c *Column, single, double string) string {
	if c.Precision > noPrecision && c.Precision <= singlePrecisionMaxBits {
		return single
	}
	return double
}

const (
	clickhouseUnsignedPrefix  = "U"
	clickhouseString          = "String"
	clickhouseFixedString     = "FixedString"
	clickhouseInt8            = "Int8"
	clickhouseInt16           = "Int16"
	clickhouseInt32           = "Int32"
	clickhouseInt64           = "Int64"
	clickhouseBool            = "Bool"
	clickhouseDecimal         = "Decimal"
	clickhouseFloat32         = "Float32"
	clickhouseFloat64         = "Float64"
	clickhouseDate            = "Date"
	clickhouseDateTime        = "DateTime"
	clickhouseDateTime64      = "DateTime64"
	clickhouseIPv6            = "IPv6"
	clickhouseArray           = "Array"
	clickhouseNullable        = "Nullable"
	clickhouseDefault         = " DEFAULT "
	clickhouseComment         = " COMMENT "
	clickhouseIndexKeyword    = "INDEX "
	clickhouseIndexType       = " TYPE "
	clickhouseTableEngine     = " ENGINE = "
	clickhousePrimaryKey      = "PRIMARY KEY"
	clickhouseAdd             = " ADD "
	opCreateAutoIncrementing  = "create auto-incrementing column "
	opCreateNullableVector    = "create nullable vector column "
	reasonClickHouseKeysOpen  = "ClickHouse does not generate integer keys; use a uuid, ulid or manual key, e.g. UnsignedBigInteger(\""
	reasonClickHouseKeysClose = "\").Primary()"
	reasonSetClickHouse       = "SET is a MySQL type; use Enum or Array(String)"
	reasonClickHouseArrays    = "ClickHouse arrays cannot be Nullable"
)

// clickhouseType maps blueprint types to ClickHouse. Nullable columns wrap
// the type in Nullable(); ClickHouse generates no keys, so auto-increment
// columns are refused (use uuid, ulid or manual keys, as the orm requires).
func (g grammar) clickhouseType(c *Column) (string, error) {
	table := c.bp.table
	if c.IsAutoIncrement {
		return noSQL, g.unsupported(table, opCreateAutoIncrementing+c.Name, reasonClickHouseKeysOpen+c.Name+reasonClickHouseKeysClose)
	}
	n := strconv.Itoa
	unsigned := map[bool]string{true: clickhouseUnsignedPrefix, false: noSQL}[c.IsUnsigned]
	var t string
	switch c.Type {
	case TypeString, TypeTinyText, TypeText, TypeMediumText, TypeLongText:
		t = clickhouseString
	case TypeChar:
		t = sqlCall(clickhouseFixedString, n(c.Length))
	case TypeTinyInteger:
		t = unsigned + clickhouseInt8
	case TypeSmallInteger, TypeYear:
		t = unsigned + clickhouseInt16
	case TypeMediumInteger, TypeInteger:
		t = unsigned + clickhouseInt32
	case TypeBigInteger:
		t = unsigned + clickhouseInt64
	case TypeBoolean:
		t = clickhouseBool
	case TypeDecimal:
		t = sqlCall(clickhouseDecimal, n(c.Precision), n(c.Scale))
	case TypeFloat:
		t = floatType(c, clickhouseFloat32, clickhouseFloat64)
	case TypeDouble:
		t = clickhouseFloat64
	case TypeDate:
		t = clickhouseDate
	case TypeTime, TypeTimeTz:
		t = clickhouseString
	case TypeDateTime, TypeDateTimeTz:
		t = clickhouseDateTime
		if c.Precision > noPrecision {
			t = sqlCall(clickhouseDateTime64, n(c.Precision))
		}
	case TypeTimestamp, TypeTimestampTz:
		t = sqlCall(clickhouseDateTime64, n(cmp.Or(c.Precision, clickhouseDefaultPrecision)))
	case TypeJSON, TypeJSONB, TypeBinary, TypeUUID, TypeULID, TypeMACAddress, TypeGeometry, TypeGeography:
		t = clickhouseString
	case TypeIPAddress:
		t = clickhouseIPv6
	case TypeEnum:
		enum, err := g.clickhouseEnum(c)
		if err != nil {
			return noSQL, err
		}
		t = enum
	case TypeSet:
		return noSQL, g.unsupported(table, opCreateSetColumn+c.Name, reasonSetClickHouse)
	case TypeVector:
		if c.IsNullable {
			return noSQL, g.unsupported(table, opCreateNullableVector+c.Name, reasonClickHouseArrays)
		}
		return sqlCall(clickhouseArray, clickhouseFloat64), nil
	default:
		return noSQL, g.unknownType(c)
	}
	if c.IsNullable {
		return sqlCall(clickhouseNullable, t), nil
	}
	return t, nil
}

const (
	clickhouseEnum8       = "Enum8"
	clickhouseEnum16      = "Enum16"
	enum8MaxValues        = 127
	enum16MaxValues       = 32767
	enumFirstValue        = 1
	opCreateEnumColumn    = "create enum column "
	opValues              = " values"
	reasonEnum16MaxValues = "Enum16 holds at most 32767 values"
)

func (g grammar) clickhouseEnum(c *Column) (string, error) {
	kind := clickhouseEnum8
	switch {
	case len(c.Allowed) > enum16MaxValues:
		return noSQL, g.unsupported(c.bp.table, opCreateEnumColumn+c.Name+opWith+sqltext.Space+strconv.Itoa(len(c.Allowed))+opValues, reasonEnum16MaxValues)
	case len(c.Allowed) > enum8MaxValues:
		kind = clickhouseEnum16
	}
	vals := make([]string, len(c.Allowed))
	for i, v := range c.Allowed {
		vals[i] = g.literal(v) + sqltext.Equals + strconv.Itoa(i+enumFirstValue)
	}
	return sqlCall(kind, vals...), nil
}

const (
	clickhouseMaterialized      = " MATERIALIZED "
	clickhouseAlias             = " ALIAS "
	opSetColumnCharsetCollation = "set the character set or collation of column "
	reasonClickHouseCollation   = "ClickHouse strings are bytes without collation"
	reasonClickHouseNoKeys      = "ClickHouse does not generate keys"
)

func (g grammar) clickhouseColumn(c *Column) (string, error) {
	table := c.bp.table
	switch {
	case c.CharsetName != noValue || c.CollationName != noValue:
		return noSQL, g.unsupported(table, opSetColumnCharsetCollation+c.Name, reasonClickHouseCollation)
	case c.OnUpdateNow:
		return noSQL, g.unsupported(table, opUpdateColumn+c.Name+opOnEveryWrite, reasonOnUpdateMySQL)
	case c.Identity != noValue:
		return noSQL, g.unsupported(table, opMakeColumn+c.Name+opIdentityColumn, reasonClickHouseNoKeys)
	}
	typ, err := g.typeOf(c)
	if err != nil {
		return noSQL, err
	}
	s := g.quote(c.Name) + sqltext.Space + typ
	switch {
	case c.StoredExpr != noValue:
		s += clickhouseMaterialized + c.StoredExpr
	case c.VirtualExpr != noValue:
		s += clickhouseAlias + c.VirtualExpr
	case c.HasDefault:
		s += clickhouseDefault + g.defaultValue(c)
	}
	if c.CommentText != noValue {
		s += clickhouseComment + g.literal(c.CommentText)
	}
	return s, nil
}

// clickhouseIndex renders a data skipping index. A plain Index becomes a
// bloom_filter index, which serves the equality lookups an index is
// declared for (Morphs' type and id included); Algorithm picks another
// TYPE such as minmax or set(100).
const (
	clickhouseBloomFilter       = "bloom_filter"
	clickhouseGranularity       = " GRANULARITY 1"
	singleColumn                = 1
	reasonClickHouseUnique      = "ClickHouse has no unique constraints; ReplacingMergeTree deduplicates by sorting key"
	reasonClickHouseSkipIndexes = "ClickHouse has data skipping indexes only; use Index(...).Algorithm(\"tokenbf_v1(...)\") or similar"
)

func (g grammar) clickhouseIndex(table string, cmd *command) (string, error) {
	op := cmd.kind.String() + sqltext.Space + cmd.index.IndexName
	switch cmd.kind {
	case cmdIndex:
	case cmdUnique:
		return noSQL, g.unsupported(table, op, reasonClickHouseUnique)
	default:
		return noSQL, g.unsupported(table, op, reasonClickHouseSkipIndexes)
	}
	expr := g.list(cmd.columns)
	switch {
	case cmd.index.Expression != noValue:
		expr = cmd.index.Expression
	case len(cmd.columns) > singleColumn:
		expr = sqltext.OpenParen + expr + sqltext.CloseParen
	}
	return clickhouseIndexKeyword + g.quote(cmd.index.IndexName) + sqltext.Space + expr + clickhouseIndexType + cmp.Or(cmd.index.Algo, clickhouseBloomFilter) + clickhouseGranularity, nil
}

func (g grammar) clickhouseKey(columns []string) string {
	if len(columns) == singleColumn {
		return g.quote(columns[firstColumn])
	}
	return sqltext.OpenParen + g.list(columns) + sqltext.CloseParen
}

const (
	clickhouseMergeTree      = "MergeTree"
	clickhouseTuple          = "tuple()"
	clickhousePartitionBy    = " PARTITION BY "
	clickhouseTTL            = " TTL "
	clickhouseSettings       = " SETTINGS "
	opDeclareKeys            = "declare a primary key, sorting key, partition key or TTL"
	opEngine                 = "engine "
	opNotMergeTree           = " is not a MergeTree engine"
	opDeclareUnsorted        = "declare Unsorted() together with a sorting or primary key"
	opUsePrimaryKey          = "use primary key ("
	opWithSortingKey         = ") with sorting key ("
	opCreateA                = "create a "
	opWithoutSortingKey      = " table without a sorting key"
	opApplySetting           = "apply setting "
	reasonUnsortedTuple      = "ORDER BY tuple() means no sorting key"
	reasonPrimaryKeyPrefix   = "a MergeTree primary key must be a prefix of the sorting key"
	reasonDeclareSortingKey  = "declare Primary(...) or OrderBy(...), or Unsorted() for ORDER BY tuple()"
	reasonSettingIdentifiers = "setting names are plain identifiers"
)

// clickhouseStorage renders the ENGINE clause and, for MergeTree engines,
// the sorting key (defaulting to the primary key), partition key and TTL.
func (g grammar) clickhouseStorage(bp *Blueprint, primary []string) (string, error) {
	engineName := cmp.Or(bp.engine, clickhouseMergeTree)
	family, _, _ := strings.Cut(engineName, sqltext.OpenParen)
	o := bp.sorting
	s := clickhouseTableEngine + engineName
	if !strings.HasSuffix(strings.TrimSpace(family), clickhouseMergeTree) {
		if len(o.orderBy) > emptyLen || o.unsorted || o.partitionBy != noValue || o.ttl != noValue || primary != nil {
			return noSQL, g.unsupported(bp.table, opDeclareKeys, opEngine+engineName+opNotMergeTree)
		}
	} else {
		switch {
		case o.unsorted && (len(o.orderBy) > emptyLen || primary != nil):
			return noSQL, g.unsupported(bp.table, opDeclareUnsorted, reasonUnsortedTuple)
		case o.unsorted:
			s += sqltext.OrderBy + clickhouseTuple
		case len(o.orderBy) > emptyLen:
			s += sqltext.OrderBy + g.clickhouseKey(o.orderBy)
			if primary != nil && (len(primary) > len(o.orderBy) || !slices.Equal(primary, o.orderBy[:len(primary)])) {
				return noSQL, g.unsupported(bp.table, opUsePrimaryKey+strings.Join(primary, sqltext.ListSeparator)+opWithSortingKey+strings.Join(o.orderBy, sqltext.ListSeparator)+sqltext.CloseParen,
					reasonPrimaryKeyPrefix)
			}
			if primary != nil && len(primary) < len(o.orderBy) {
				s += sqltext.Space + clickhousePrimaryKey + sqltext.Space + g.clickhouseKey(primary)
			}
		case primary != nil:
			s += sqltext.OrderBy + g.clickhouseKey(primary)
		default:
			return noSQL, g.unsupported(bp.table, opCreateA+engineName+opWithoutSortingKey, reasonDeclareSortingKey)
		}
		if o.partitionBy != noValue {
			s += clickhousePartitionBy + o.partitionBy
		}
		if o.ttl != noValue {
			s += clickhouseTTL + o.ttl
		}
	}
	if len(o.settings) > emptyLen {
		parts := make([]string, len(o.settings))
		for i, st := range o.settings {
			if !settingName.MatchString(st.name) {
				return noSQL, g.unsupported(bp.table, opApplySetting+strconv.Quote(st.name), reasonSettingIdentifiers)
			}
			parts[i] = st.name + sqltext.Equals + g.literal(st.value)
		}
		s += clickhouseSettings + strings.Join(parts, sqltext.ListSeparator)
	}
	if bp.comment != noValue {
		s += clickhouseComment + g.literal(bp.comment)
	}
	return s, nil
}
