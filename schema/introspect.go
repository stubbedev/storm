package schema

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"

	"github.com/stubbedev/storm/internal/sqltext"
)

const (
	indexKindUnique  = "unique"
	indexKindPrimary = "primary"
	primaryIndexName = "primary"
	columnSeparator  = ","
	quotedMinLen     = 2
	quoteLen         = 1
	firstByte        = 0
	notFound         = -1
	deleteSpan       = 1
)

const (
	errFmtColumnNotFound   = "schema: column %s.%s not found"
	errFmtDropCycle        = "schema: duckdb: tables %s reference each other in a cycle; drop them by hand"
	errFmtReadDependents   = "schema: reading what depends on table %s: %w"
	errFmtReadOwned        = "schema: reading what table %s owns: %w"
	opList                 = "list "
	opRenameTable          = "rename table "
	whatTables             = "tables"
	whatViews              = "views"
	whatColumns            = "columns"
	whatIndexes            = "indexes"
	whatForeignKeys        = "foreign keys"
	reasonNoIntrospection  = "introspection is not implemented for this engine"
	reasonDuckDBRenameOpen = "DuckDB cannot rename a table while "
	reasonDuckDBRenameEnd  = "; create the new table and copy the rows"
)

// ColumnInfo describes an existing column (Schema::getColumns).
type ColumnInfo struct {
	Name          string
	Type          string
	Nullable      bool
	Default       *string
	AutoIncrement bool
}

// IndexInfo describes an existing index (Schema::getIndexes).
type IndexInfo struct {
	Name    string
	Columns []string
	Unique  bool
	Primary bool
}

// ForeignKeyInfo describes an existing foreign key (Schema::getForeignKeys).
type ForeignKeyInfo struct {
	Name           string
	Columns        []string
	ForeignTable   string
	ForeignColumns []string
	OnUpdate       string
	OnDelete       string
}

// Tables lists the user tables on the connection (Schema::getTableListing).
func (s *Builder) Tables(ctx context.Context) ([]string, error) {
	if ds, ok, err := s.docStore(ctx); err != nil || ok {
		if err != nil {
			return nil, err
		}
		return docCollections(ctx, ds)
	}
	x, err := s.session(ctx)
	if err != nil {
		return nil, err
	}
	return x.tables(ctx)
}

// Columns lists column names (Schema::getColumnListing).
func (s *Builder) Columns(ctx context.Context, table string) ([]string, error) {
	cols, err := s.GetColumns(ctx, table)
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.Name
	}
	return names, err
}

// GetColumns describes the columns of table. MariaDB defaults are reported
// as MySQL reports them: unquoted literals, nil for no default.
func (s *Builder) GetColumns(ctx context.Context, table string) ([]ColumnInfo, error) {
	if ds, ok, err := s.docStore(ctx); err != nil || ok {
		if err != nil {
			return nil, err
		}
		return s.docColumns(ctx, ds, table)
	}
	x, err := s.session(ctx)
	if err != nil {
		return nil, err
	}
	return x.columns(ctx, table)
}

// GetIndexes describes the indexes of table, including the primary key.
func (s *Builder) GetIndexes(ctx context.Context, table string) ([]IndexInfo, error) {
	if ds, ok, err := s.docStore(ctx); err != nil || ok {
		if err != nil {
			return nil, err
		}
		return s.docIndexes(ctx, ds, table)
	}
	x, err := s.session(ctx)
	if err != nil {
		return nil, err
	}
	return x.indexes(ctx, table)
}

// GetForeignKeys describes the foreign keys of table. SQLite does not name
// foreign keys; they are reported under Laravel's conventional name.
func (s *Builder) GetForeignKeys(ctx context.Context, table string) ([]ForeignKeyInfo, error) {
	if _, ok, err := s.docStore(ctx); err != nil || ok {
		return nil, err
	}
	x, err := s.session(ctx)
	if err != nil {
		return nil, err
	}
	return x.foreignKeys(ctx, table)
}

// HasIndex reports whether table has an index with the given name or on
// exactly the given columns; kind optionally filters by "unique" or "primary".
func (s *Builder) HasIndex(ctx context.Context, table string, nameOrCols []string, kind ...string) (bool, error) {
	idxs, err := s.GetIndexes(ctx, table)
	if err != nil {
		return false, err
	}
	for _, i := range idxs {
		match := len(nameOrCols) == singleColumn && i.Name == nameOrCols[firstColumn] || slices.Equal(i.Columns, nameOrCols)
		switch first(kind, noValue) {
		case indexKindUnique:
			match = match && i.Unique
		case indexKindPrimary:
			match = match && i.Primary
		}
		if match {
			return true, nil
		}
	}
	return false, nil
}

// GetColumnType returns the database type of a column.
func (s *Builder) GetColumnType(ctx context.Context, table, column string) (string, error) {
	cols, err := s.GetColumns(ctx, table)
	if err != nil {
		return noValue, err
	}
	for _, c := range cols {
		if c.Name == column {
			return c.Type, nil
		}
	}
	return noValue, fmt.Errorf(errFmtColumnNotFound, table, column)
}

// introspect runs the query for the session's engine and calls each for
// every row.
func (x session) introspect(ctx context.Context, what string, queries map[engine]string, args []any, each func(*sql.Rows) error) error {
	q, ok := queries[x.g.dialect()]
	if !ok {
		return x.g.unsupported(noTable, opList+what, reasonNoIntrospection)
	}
	return x.query(ctx, q, args, each)
}

// pgUserRelation keeps relations an extension owns (PostGIS's
// spatial_ref_sys and geometry_columns) out of listings, since dropping
// them fails and they are not the user's schema.
const pgUserRelation = "NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e')"

const (
	sqliteTablesQuery   = "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
	postgresTablesQuery = `SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE c.relkind IN ('r', 'p') AND n.nspname = current_schema() AND ` + pgUserRelation + ` ORDER BY c.relname`
	mysqlTablesQuery      = "SELECT table_name FROM information_schema.tables WHERE table_schema = database() AND table_type = 'BASE TABLE' ORDER BY table_name"
	duckdbTablesQuery     = "SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema() AND table_type = 'BASE TABLE' ORDER BY table_name"
	clickhouseTablesQuery = "SELECT name FROM system.tables WHERE database = currentDatabase() AND engine NOT IN ('View', 'MaterializedView') AND NOT startsWith(name, '.inner') ORDER BY name"
)

func (x session) tables(ctx context.Context) ([]string, error) {
	var out []string
	err := x.introspect(ctx, whatTables, map[engine]string{
		engineSQLite:     sqliteTablesQuery,
		enginePostgres:   postgresTablesQuery,
		engineMySQL:      mysqlTablesQuery,
		engineDuckDB:     duckdbTablesQuery,
		engineClickHouse: clickhouseTablesQuery,
	}, nil, func(r *sql.Rows) error {
		var n string
		if err := r.Scan(&n); err != nil {
			return err
		}
		out = append(out, n)
		return nil
	})
	return out, err
}

const (
	sqliteViewsQuery   = "SELECT name FROM sqlite_master WHERE type = 'view' ORDER BY name"
	postgresViewsQuery = `SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE c.relkind = 'v' AND n.nspname = current_schema() AND ` + pgUserRelation + ` ORDER BY c.relname`
	mysqlViewsQuery      = "SELECT table_name FROM information_schema.views WHERE table_schema = database() ORDER BY table_name"
	duckdbViewsQuery     = "SELECT view_name FROM duckdb_views() WHERE NOT internal AND schema_name = current_schema() ORDER BY view_name"
	clickhouseViewsQuery = "SELECT name FROM system.tables WHERE database = currentDatabase() AND engine IN ('View', 'MaterializedView') ORDER BY name"
)

func (x session) views(ctx context.Context) ([]string, error) {
	var out []string
	err := x.introspect(ctx, whatViews, map[engine]string{
		engineSQLite:     sqliteViewsQuery,
		enginePostgres:   postgresViewsQuery,
		engineMySQL:      mysqlViewsQuery,
		engineDuckDB:     duckdbViewsQuery,
		engineClickHouse: clickhouseViewsQuery,
	}, nil, func(r *sql.Rows) error {
		var n string
		if err := r.Scan(&n); err != nil {
			return err
		}
		out = append(out, n)
		return nil
	})
	return out, err
}

const (
	sqliteColumnsQuery     = `SELECT name, type, "notnull" = 0, dflt_value, pk = 1 AND lower(type) = 'integer' FROM pragma_table_xinfo(?) WHERE hidden != 1 ORDER BY cid`
	postgresColumnsQuery   = `SELECT column_name, data_type, is_nullable = 'YES', column_default, coalesce(column_default LIKE 'nextval(%', false) OR is_identity = 'YES' FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1 ORDER BY ordinal_position`
	mysqlColumnsQuery      = `SELECT column_name, column_type, is_nullable = 'YES', column_default, extra LIKE '%auto_increment%' FROM information_schema.columns WHERE table_schema = database() AND table_name = ? ORDER BY ordinal_position`
	duckdbColumnsQuery     = `SELECT column_name, data_type, is_nullable = 'YES', column_default, coalesce(column_default LIKE 'nextval(%', false) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = ? ORDER BY ordinal_position`
	clickhouseColumnsQuery = `SELECT name, type, type LIKE 'Nullable(%' OR type LIKE 'LowCardinality(Nullable(%', if(default_kind = 'DEFAULT', default_expression, NULL), false FROM system.columns WHERE database = currentDatabase() AND table = ? ORDER BY position`
)

func (x session) columns(ctx context.Context, table string) ([]ColumnInfo, error) {
	var sqliteDefs map[string]string
	if x.g.engine == engineSQLite {
		create, _, err := x.sqliteCreateSQL(ctx, table)
		if err != nil {
			return nil, err
		}
		sqliteDefs = parseCreate(create).defs
	}
	var out []ColumnInfo
	err := x.introspect(ctx, whatColumns, map[engine]string{
		engineSQLite:     sqliteColumnsQuery,
		enginePostgres:   postgresColumnsQuery,
		engineMySQL:      mysqlColumnsQuery,
		engineDuckDB:     duckdbColumnsQuery,
		engineClickHouse: clickhouseColumnsQuery,
	}, []any{table}, func(r *sql.Rows) error {
		var c ColumnInfo
		var def sql.NullString
		var auto bool
		if err := r.Scan(&c.Name, &c.Type, &c.Nullable, &def, &auto); err != nil {
			return err
		}
		if def.Valid {
			c.Default = &def.String
		}
		if x.g.engine == engineMariaDB && c.Default != nil {
			c.Default = mariadbDefault(*c.Default)
		}
		c.AutoIncrement = auto && (x.g.engine != engineSQLite || autoincrementDef(sqliteDefs[c.Name]))
		out = append(out, c)
		return nil
	})
	return out, err
}

const (
	mariadbEscapedQuote          = string(sqltext.Backslash) + string(sqltext.SingleQuote)
	mariadbEscapedNewline        = `\n`
	mariadbEscapedCarriageReturn = `\r`
	mariadbEscapedTab            = `\t`
	mariadbEscapedNUL            = `\0`
	carriageReturn               = "\r"
	tab                          = "\t"
	nul                          = "\x00"
	mariadbCurrentTimestamp      = "current_timestamp"
	emptyArgs                    = sqltext.OpenParen + sqltext.CloseParen
)

var mariadbUnescape = strings.NewReplacer(
	sqltext.EscapedSingleQuote, string(sqltext.SingleQuote),
	sqltext.EscapedBackslash, string(sqltext.Backslash),
	mariadbEscapedQuote, string(sqltext.SingleQuote),
	mariadbEscapedNewline, string(sqltext.Newline),
	mariadbEscapedCarriageReturn, carriageReturn,
	mariadbEscapedTab, tab,
	mariadbEscapedNUL, nul,
)

// mariadbDefault turns MariaDB's column_default, which is an SQL
// expression ('abc', NULL, current_timestamp()), into MySQL's form.
func mariadbDefault(def string) *string {
	switch {
	case def == sqltext.Null:
		return nil
	case len(def) >= quotedMinLen && def[firstByte] == sqltext.SingleQuote && def[len(def)-quoteLen] == sqltext.SingleQuote:
		v := mariadbUnescape.Replace(def[quoteLen : len(def)-quoteLen])
		return &v
	case strings.HasPrefix(def, mariadbCurrentTimestamp+sqltext.OpenParen):
		v := sqltext.CurrentTimestamp + strings.TrimSuffix(strings.TrimPrefix(def, mariadbCurrentTimestamp), emptyArgs)
		return &v
	}
	return &def
}

const (
	sqliteIndexesQuery = `SELECT il.name, group_concat(ii.name, ',' ORDER BY ii.seqno), il."unique", il.origin = 'pk'
			FROM pragma_index_list(?) AS il JOIN pragma_index_info(il.name) AS ii
			GROUP BY il.name, il."unique", il.origin`
	postgresIndexesQuery = `SELECT ic.relname, coalesce(string_agg(a.attname, ',' ORDER BY array_position(i.indkey::int2[], a.attnum)), ''), i.indisunique, i.indisprimary
			FROM pg_index i
			JOIN pg_class tc ON tc.oid = i.indrelid
			JOIN pg_class ic ON ic.oid = i.indexrelid
			JOIN pg_namespace n ON n.oid = tc.relnamespace
			LEFT JOIN pg_attribute a ON a.attrelid = tc.oid AND a.attnum = ANY(i.indkey) AND a.attnum > 0
			WHERE tc.relname = $1 AND n.nspname = current_schema()
			GROUP BY ic.relname, i.indisunique, i.indisprimary`
	mysqlIndexesQuery = `SELECT index_name, group_concat(column_name ORDER BY seq_in_index), non_unique = 0, index_name = 'PRIMARY'
			FROM information_schema.statistics WHERE table_schema = database() AND table_name = ?
			GROUP BY index_name, non_unique`
	duckdbIndexesQuery = `SELECT constraint_name, list_transform(constraint_column_names, lambda c: '"' || replace(c, '"', '""') || '"')::VARCHAR,
				true, constraint_type = 'PRIMARY KEY'
			FROM duckdb_constraints() WHERE table_name = ? AND schema_name = current_schema() AND constraint_type IN ('PRIMARY KEY', 'UNIQUE')
			UNION ALL
			SELECT index_name, expressions, is_unique, is_primary FROM duckdb_indexes() WHERE table_name = ? AND schema_name = current_schema()`
	clickhouseIndexesQuery = `SELECT name, expr, false, false FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = ?
			UNION ALL
			SELECT 'primary', primary_key, false, true FROM system.tables WHERE database = currentDatabase() AND name = ? AND primary_key != ''`
)

func (x session) indexes(ctx context.Context, table string) ([]IndexInfo, error) {
	var out []IndexInfo
	err := x.introspect(ctx, whatIndexes, map[engine]string{
		engineSQLite:     sqliteIndexesQuery,
		enginePostgres:   postgresIndexesQuery,
		engineMySQL:      mysqlIndexesQuery,
		engineDuckDB:     duckdbIndexesQuery,
		engineClickHouse: clickhouseIndexesQuery,
	}, x.tableArgs(table), func(r *sql.Rows) error {
		var i IndexInfo
		var cols sql.NullString
		if err := r.Scan(&i.Name, &cols, &i.Unique, &i.Primary); err != nil {
			return err
		}
		i.Columns = x.indexColumns(cols.String)
		out = append(out, i)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if x.g.engine == engineSQLite && !slices.ContainsFunc(out, func(i IndexInfo) bool { return i.Primary }) {
		pk, err := x.sqlitePrimaryKey(ctx, table)
		if err != nil {
			return nil, err
		}
		if len(pk) > emptyLen {
			out = append(out, IndexInfo{Name: primaryIndexName, Columns: pk, Unique: true, Primary: true})
		}
	}
	slices.SortFunc(out, func(a, b IndexInfo) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

// tableArgs binds the table name once per placeholder of the indexes
// query, which the engines whose query is a union take twice.
func (x session) tableArgs(table string) []any {
	if x.g.engine == engineDuckDB || x.g.engine == engineClickHouse {
		return []any{table, table}
	}
	return []any{table}
}

const (
	expressionListDelimiters = string(sqltext.OpenBracket) + string(sqltext.CloseBracket) + sqltext.OpenParen + sqltext.CloseParen
	expressionQuotes         = string(sqltext.SingleQuote) + string(sqltext.Backtick)
)

// indexColumns splits an index's column list: comma separated names, or
// the expression lists DuckDB (['"a b"', c]) and ClickHouse ((a, b))
// report, with identifier quoting removed.
func (x session) indexColumns(cols string) []string {
	cols = strings.TrimSpace(cols)
	if cols == noValue {
		return nil
	}
	if x.g.engine == engineDuckDB || x.g.engine == engineClickHouse {
		cols = strings.Trim(cols, expressionListDelimiters)
	}
	parts := strings.Split(cols, columnSeparator)
	for i, p := range parts {
		p = strings.Trim(strings.TrimSpace(p), expressionQuotes)
		if len(p) >= quotedMinLen && p[firstByte] == sqltext.DoubleQuote && p[len(p)-quoteLen] == sqltext.DoubleQuote {
			p = strings.ReplaceAll(p[quoteLen:len(p)-quoteLen], sqltext.EscapedDoubleQuote, string(sqltext.DoubleQuote))
		}
		parts[i] = p
	}
	return parts
}

const sqlitePrimaryKeyQuery = "SELECT name FROM pragma_table_info(?) WHERE pk > 0 ORDER BY pk"

// sqlitePrimaryKey reads the primary key columns in key order; rowid
// primary keys have no index entry, so Laravel reports them this way.
func (x session) sqlitePrimaryKey(ctx context.Context, table string) ([]string, error) {
	var pk []string
	err := x.query(ctx, sqlitePrimaryKeyQuery, []any{table}, func(r *sql.Rows) error {
		var n string
		if err := r.Scan(&n); err != nil {
			return err
		}
		pk = append(pk, n)
		return nil
	})
	return pk, err
}

const sqliteCreateSQLQuery = "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?"

// sqliteCreateSQL returns the CREATE TABLE statement SQLite stored for table.
func (x session) sqliteCreateSQL(ctx context.Context, table string) (create string, found bool, err error) {
	err = x.query(ctx, sqliteCreateSQLQuery, []any{table}, func(r *sql.Rows) error {
		found = true
		return r.Scan(&create)
	})
	return create, found, err
}

const (
	pgActionNoAction   = "a"
	pgActionRestrict   = "r"
	pgActionCascade    = "c"
	pgActionSetNull    = "n"
	pgActionSetDefault = "d"
)

const (
	sqliteForeignKeysQuery = `SELECT id, group_concat("from", ','), "table",
				coalesce(group_concat("to", ','), (SELECT group_concat(name, ',') FROM (SELECT name FROM pragma_table_info(fk."table") WHERE pk > 0 ORDER BY pk))),
				on_update, on_delete
			FROM (SELECT * FROM pragma_foreign_key_list(?) ORDER BY id, seq) AS fk GROUP BY id, "table", on_update, on_delete`
	postgresForeignKeysQuery = `SELECT c.conname, string_agg(la.attname, ',' ORDER BY k.ord), ft.relname, string_agg(fa.attname, ',' ORDER BY k.ord), c.confupdtype, c.confdeltype
			FROM pg_constraint c
			JOIN pg_class t ON t.oid = c.conrelid
			JOIN pg_class ft ON ft.oid = c.confrelid
			JOIN pg_namespace n ON n.oid = t.relnamespace
			CROSS JOIN LATERAL unnest(c.conkey, c.confkey) WITH ORDINALITY AS k(l, f, ord)
			JOIN pg_attribute la ON la.attrelid = c.conrelid AND la.attnum = k.l
			JOIN pg_attribute fa ON fa.attrelid = c.confrelid AND fa.attnum = k.f
			WHERE c.contype = 'f' AND t.relname = $1 AND n.nspname = current_schema()
			GROUP BY c.conname, ft.relname, c.confupdtype, c.confdeltype`
	mysqlForeignKeysQuery = `SELECT kc.constraint_name, group_concat(kc.column_name ORDER BY kc.ordinal_position), kc.referenced_table_name,
				group_concat(kc.referenced_column_name ORDER BY kc.ordinal_position), rc.update_rule, rc.delete_rule
			FROM information_schema.key_column_usage kc
			JOIN information_schema.referential_constraints rc
				ON rc.constraint_schema = kc.table_schema AND rc.constraint_name = kc.constraint_name
			WHERE kc.table_schema = database() AND kc.table_name = ? AND kc.referenced_table_name IS NOT NULL
			GROUP BY kc.constraint_name, kc.referenced_table_name, rc.update_rule, rc.delete_rule`
	duckdbForeignKeysQuery = `SELECT constraint_name, array_to_string(constraint_column_names, ','), referenced_table,
				array_to_string(referenced_column_names, ','), 'no action', 'no action'
			FROM duckdb_constraints() WHERE table_name = ? AND schema_name = current_schema() AND constraint_type = 'FOREIGN KEY'`
)

func (x session) foreignKeys(ctx context.Context, table string) ([]ForeignKeyInfo, error) {
	if x.g.engine == engineClickHouse {
		return nil, nil
	}
	var sqliteNames map[string]string
	if x.g.engine == engineSQLite {
		create, _, err := x.sqliteCreateSQL(ctx, table)
		if err != nil {
			return nil, err
		}
		sqliteNames = parseCreate(create).fkNames
	}
	var out []ForeignKeyInfo
	actions := map[string]string{
		pgActionNoAction: actionNoAction, pgActionRestrict: actionRestrict, pgActionCascade: actionCascade,
		pgActionSetNull: actionSetNull, pgActionSetDefault: actionSetDefault,
	}
	err := x.introspect(ctx, whatForeignKeys, map[engine]string{
		engineSQLite:   sqliteForeignKeysQuery,
		enginePostgres: postgresForeignKeysQuery,
		engineMySQL:    mysqlForeignKeysQuery,
		engineDuckDB:   duckdbForeignKeysQuery,
	}, []any{table}, func(r *sql.Rows) error {
		var f ForeignKeyInfo
		var cols, fcols string
		if err := r.Scan(&f.Name, &cols, &f.ForeignTable, &fcols, &f.OnUpdate, &f.OnDelete); err != nil {
			return err
		}
		f.Columns, f.ForeignColumns = strings.Split(cols, columnSeparator), strings.Split(fcols, columnSeparator)
		if a, ok := actions[f.OnUpdate]; ok {
			f.OnUpdate, f.OnDelete = a, actions[f.OnDelete]
		}
		f.OnUpdate, f.OnDelete = strings.ToLower(f.OnUpdate), strings.ToLower(f.OnDelete)
		if x.g.engine == engineSQLite {
			f.Name = cmp.Or(sqliteNames[strings.Join(f.Columns, columnSeparator)], indexName(table, suffixForeign, f.Columns))
		}
		out = append(out, f)
		return nil
	})
	slices.SortFunc(out, func(a, b ForeignKeyInfo) int { return strings.Compare(a.Name, b.Name) })
	return out, err
}

const (
	duckdbSequenceDefaultsQuery = `SELECT table_name, column_default FROM duckdb_columns()
		WHERE schema_name = current_schema() AND column_default LIKE 'nextval(''%'')' ORDER BY table_name, column_index`
	duckdbNextvalOpen  = sqlNextval + sqltext.OpenParen + string(sqltext.SingleQuote)
	duckdbNextvalClose = string(sqltext.SingleQuote) + sqltext.CloseParen
	sqlDropSequence    = "DROP SEQUENCE " + sqlIfExists
)

// duckdbSequenceDrops returns DROP SEQUENCE statements for the sequences
// the tables' column defaults draw from (nextval('"t_id_seq"')).
func (x session) duckdbSequenceDrops(ctx context.Context, tables []string) ([]string, error) {
	var stmts []string
	err := x.query(ctx, duckdbSequenceDefaultsQuery,
		nil, func(r *sql.Rows) error {
			var table, def string
			if err := r.Scan(&table, &def); err != nil {
				return err
			}
			if !slices.Contains(tables, table) {
				return nil
			}
			seq := strings.ReplaceAll(strings.TrimSuffix(strings.TrimPrefix(def, duckdbNextvalOpen), duckdbNextvalClose), sqltext.EscapedSingleQuote, string(sqltext.SingleQuote))
			stmts = append(stmts, sqlDropSequence+seq)
			return nil
		})
	return stmts, err
}

const duckdbReferencesQuery = `SELECT table_name, referenced_table FROM duckdb_constraints()
		WHERE schema_name = current_schema() AND constraint_type = 'FOREIGN KEY' ORDER BY table_name, referenced_table`

// duckdbDropOrder orders tables so that every table is dropped before the
// tables its foreign keys reference; DuckDB cannot disable foreign keys.
func (x session) duckdbDropOrder(ctx context.Context, tables []string) ([]string, error) {
	children := map[string][]string{}
	err := x.query(ctx, duckdbReferencesQuery,
		nil, func(r *sql.Rows) error {
			var child, parent string
			if err := r.Scan(&child, &parent); err != nil {
				return err
			}
			if child != parent {
				children[parent] = append(children[parent], child)
			}
			return nil
		})
	if err != nil {
		return nil, err
	}
	remaining := slices.Clone(tables)
	ordered := make([]string, emptyLen, len(tables))
	for len(remaining) > emptyLen {
		i := slices.IndexFunc(remaining, func(t string) bool {
			return !slices.ContainsFunc(children[t], func(c string) bool { return slices.Contains(remaining, c) })
		})
		if i == notFound {
			return nil, fmt.Errorf(errFmtDropCycle, strings.Join(remaining, sqltext.ListSeparator))
		}
		ordered = append(ordered, remaining[i])
		remaining = slices.Delete(remaining, i, i+deleteSpan)
	}
	return ordered, nil
}

const duckdbRenameBlockersQuery = `SELECT 'its column ' || column_name || ' draws from a sequence named after it' FROM duckdb_columns()
			WHERE table_name = ? AND schema_name = current_schema() AND column_default LIKE 'nextval(%'
		UNION ALL
		SELECT 'it has index ' || index_name FROM duckdb_indexes() WHERE table_name = ? AND schema_name = current_schema()
		UNION ALL
		SELECT 'table ' || table_name || ' references it' FROM duckdb_constraints()
			WHERE constraint_type = 'FOREIGN KEY' AND referenced_table = ? AND schema_name = current_schema()
		ORDER BY 1`

// duckdbRenameRefusal refuses renaming a DuckDB table that a sequence
// feeds, that has indexes or that a foreign key references: DuckDB
// cannot rename the first two, and refuses the rename for the last.
func (x session) duckdbRenameRefusal(ctx context.Context, table string) error {
	var reasons []string
	err := x.query(ctx, duckdbRenameBlockersQuery, []any{table, table, table}, func(r *sql.Rows) error {
		var reason string
		if err := r.Scan(&reason); err != nil {
			return err
		}
		reasons = append(reasons, reason)
		return nil
	})
	if err != nil {
		return fmt.Errorf(errFmtReadDependents, table, err)
	}
	if len(reasons) > emptyLen {
		return x.g.unsupported(table, opRenameTable+table, reasonDuckDBRenameOpen+strings.Join(reasons, sqltext.ListSeparator)+reasonDuckDBRenameEnd)
	}
	return nil
}

const mysqlAlsoAdd = ", ADD "

// mysqlOwnedRenames renames the foreign keys of table from named after
// it: MySQL and MariaDB foreign key names are global to the database and
// cannot be renamed in place, so each is dropped and added again.
func (x session) mysqlOwnedRenames(ctx context.Context, from, to string) ([]string, error) {
	fks, err := x.foreignKeys(ctx, from)
	if err != nil {
		return nil, err
	}
	var stmts []string
	for _, f := range fks {
		renamed, ok := renamedOwned(f.Name, from, to)
		if !ok {
			continue
		}
		ref := f.ForeignTable
		if ref == from {
			ref = to
		}
		def, err := x.g.foreign(to, &Foreign{Name: renamed, Columns: f.Columns, RefTable: ref, RefColumns: f.ForeignColumns, OnDel: f.OnDelete, OnUpd: f.OnUpdate})
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, sqltext.AlterTable+x.g.quote(to)+sqlDropForeignKey+x.g.quote(f.Name)+mysqlAlsoAdd+def)
	}
	return stmts, nil
}

const (
	postgresOwnedQuery = `SELECT 'constraint', c.conname FROM pg_constraint c
			JOIN pg_class t ON t.oid = c.conrelid JOIN pg_namespace n ON n.oid = t.relnamespace
			WHERE t.relname = $1 AND n.nspname = current_schema() AND c.contype IN ('p', 'u', 'c', 'f', 'x')
		UNION ALL
		SELECT 'index', i.relname FROM pg_index ix
			JOIN pg_class i ON i.oid = ix.indexrelid JOIN pg_class t ON t.oid = ix.indrelid JOIN pg_namespace n ON n.oid = t.relnamespace
			WHERE t.relname = $1 AND n.nspname = current_schema()
			AND NOT EXISTS (SELECT 1 FROM pg_constraint c WHERE c.conindid = i.oid AND c.conrelid = t.oid AND c.contype IN ('p', 'u', 'x'))
		UNION ALL
		SELECT 'sequence', s.relname FROM pg_class s
			JOIN pg_depend d ON d.objid = s.oid AND d.classid = 'pg_class'::regclass AND d.refclassid = 'pg_class'::regclass
			JOIN pg_class t ON t.oid = d.refobjid JOIN pg_namespace n ON n.oid = t.relnamespace
			WHERE s.relkind = 'S' AND t.relname = $1 AND n.nspname = current_schema()
		ORDER BY 1, 2`
	pgOwnedSequence  = "sequence"
	pgOwnedIndex     = "index"
	sqlAlterSequence = "ALTER SEQUENCE "
)

// postgresOwnedRenames renames the constraints, indexes and sequences of
// table from that are named after it, so that they follow the table and
// a new table called from can take its names again.
func (x session) postgresOwnedRenames(ctx context.Context, from, to string) ([]string, error) {
	var stmts []string
	err := x.query(ctx, postgresOwnedQuery, []any{from}, func(r *sql.Rows) error {
		var kind, name string
		if err := r.Scan(&kind, &name); err != nil {
			return err
		}
		renamed, ok := renamedOwned(name, from, to)
		switch {
		case !ok:
		case kind == pgOwnedSequence:
			stmts = append(stmts, sqlAlterSequence+x.g.quote(name)+sqlRenameTo+x.g.quote(renamed))
		case kind == pgOwnedIndex:
			stmts = append(stmts, sqlAlterIndex+x.g.quote(name)+sqlRenameTo+x.g.quote(renamed))
		default:
			stmts = append(stmts, sqltext.AlterTable+x.g.quote(to)+sqlRenameConstraint+x.g.quote(name)+sqlTo+x.g.quote(renamed))
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf(errFmtReadOwned, from, err)
	}
	return stmts, nil
}
