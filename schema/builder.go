package schema

import (
	"context"
	"database/sql"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/stubbedev/storm/internal/sqltext"
	"github.com/stubbedev/storm/orm"
)

const (
	opRenameCollection     = "rename collection"
	opCreateDatabase       = "create a database"
	opDropDatabase         = "drop a database"
	opListViews            = "list views"
	opCreateView           = "create a view"
	opDropView             = "drop a view"
	opDropViews            = "drop views"
	opDropCollection       = "drop collection"
	opDisableForeignChecks = "disable foreign key checks"
)

const (
	reasonDocDatabases     = "document stores create databases and collections on first write"
	reasonFileDatabases    = "its databases are files; open one with orm.Open"
	reasonViewsAreSQL      = "views are SQL"
	reasonDuckDBForeignKey = "DuckDB always enforces foreign keys"
)

const (
	sqlCreateDatabase          = "CREATE DATABASE "
	sqlDropDatabaseIfExists    = "DROP DATABASE IF EXISTS "
	sqlCreateView              = "CREATE VIEW "
	sqlDropView                = "DROP VIEW "
	sqlDropViewIfExists        = "DROP VIEW IF EXISTS "
	sqlDropTableIfExists       = "DROP TABLE IF EXISTS "
	sqlCascade                 = " CASCADE"
	sqlDeferConstraints        = "SET CONSTRAINTS ALL DEFERRED"
	sqlImmediateConstraints    = "SET CONSTRAINTS ALL IMMEDIATE"
	sqlMySQLForeignKeyChecks   = "SELECT @@SESSION.foreign_key_checks"
	sqlSQLiteForeignKeys       = "PRAGMA foreign_keys"
	sqlMySQLNoBackslashEscapes = "SELECT @@SESSION.sql_mode LIKE '%NO_BACKSLASH_ESCAPES%'"
)

const (
	errFmtDuckDBDropAndChange   = "schema: duckdb cannot drop and change table %s in one transaction: the drops must commit before the table changes; mark the migration NoTransaction or split it into two"
	errFmtSQLiteForeignKeysInTx = "schema: sqlite cannot disable foreign keys on connection %q inside a transaction, where PRAGMA foreign_keys is ignored; run outside it (Migration.NoTransaction)"
	errFmtReenableForeignKeys   = "schema: re-enabling foreign key checks on connection %q: %w"
	errFmtReadForeignKeys       = "schema: reading foreign key enforcement on connection %q: %w"
	errFmtResolveConnection     = "schema: resolving connection %q: %w"
	errFmtNoDatabaseHandle      = "schema: connection %q has no database handle"
	errFmtReadSQLMode           = "schema: reading the sql_mode of %q: %w"
	errFmtNoSQLDialect          = "schema: connection %q has no SQL dialect"
	errFmtNoSingleConnection    = "schema: connection %q (%T) cannot hand out a single connection"
	errFmtTakeConnection        = "schema: taking a connection from %q: %w"
	errFmtDiscardConnection     = "schema: discarding connection on %q: %w"
	errFmtNoReadHandle          = "schema: connection %q has no database handle to read from"
	errFmtReadRows              = "schema: reading %s: %w"
)

const minTransactionalStatements = 2

// Builder runs schema operations on one connection (the Schema facade).
type Builder struct {
	conn    string
	pretend *[]string // when set, statements are collected instead of run
}

// On returns a builder for a named connection (Schema::connection()).
func On(conn string) *Builder { return &Builder{conn: conn} }

// Default returns a builder for the default connection.
func Default() *Builder { return On(orm.DefaultConnection) }

// Package-level shortcuts on the default connection.

func Create(ctx context.Context, table string, fn func(*Blueprint)) error {
	return Default().Create(ctx, table, fn)
}

func Table(ctx context.Context, table string, fn func(*Blueprint)) error {
	return Default().Table(ctx, table, fn)
}

func Drop(ctx context.Context, table string) error { return Default().Drop(ctx, table) }

func DropIfExists(ctx context.Context, table string) error {
	return Default().DropIfExists(ctx, table)
}

func Rename(ctx context.Context, from, to string) error { return Default().Rename(ctx, from, to) }

func HasTable(ctx context.Context, table string) (bool, error) {
	return Default().HasTable(ctx, table)
}

func HasColumn(ctx context.Context, table, column string) (bool, error) {
	return Default().HasColumn(ctx, table, column)
}

// Create creates table from the blueprint built by fn.
func (s *Builder) Create(ctx context.Context, table string, fn func(*Blueprint)) error {
	bp := &Blueprint{table: table}
	fn(bp)
	if ds, ok, err := s.docStore(ctx); err != nil || ok {
		return thenRun(err, func() error { return s.docCreate(ctx, ds, bp) })
	}
	return s.run(ctx, func(g grammar) ([]string, error) { return g.compileCreate(bp) })
}

// CreateIfNotExists is Create with IF NOT EXISTS; running it again leaves
// the table, its indexes and its sequences untouched.
func (s *Builder) CreateIfNotExists(ctx context.Context, table string, fn func(*Blueprint)) error {
	bp := &Blueprint{table: table, ifNot: true}
	fn(bp)
	if ds, ok, err := s.docStore(ctx); err != nil || ok {
		return thenRun(err, func() error { return s.docCreate(ctx, ds, bp) })
	}
	return s.run(ctx, func(g grammar) ([]string, error) { return g.compileCreate(bp) })
}

// Table alters an existing table: add, change, rename or drop columns,
// indexes and keys. Index and constraint drops run first. On SQLite,
// alterations ALTER TABLE cannot express rebuild the table. DuckDB keeps a
// dropped index until commit, blocking column changes in the same
// transaction, so there the drops commit on their own before the rest.
func (s *Builder) Table(ctx context.Context, table string, fn func(*Blueprint)) error {
	bp := &Blueprint{table: table}
	fn(bp)
	if ds, ok, err := s.docStore(ctx); err != nil || ok {
		return thenRun(err, func() error { return s.docAlter(ctx, ds, bp) })
	}
	x, err := s.session(ctx)
	if err != nil {
		return err
	}
	drops, stmts, err := x.g.compileAlterPhases(bp)
	if errors.Is(err, errRebuild) {
		return s.rebuildSQLite(ctx, x, bp)
	}
	if err != nil {
		return err
	}
	if x.g.engine == engineDuckDB && len(drops) > emptyLen && len(stmts) > emptyLen {
		if _, inTx := x.db.(*sql.Tx); inTx && x.pretend == nil {
			return fmt.Errorf(errFmtDuckDBDropAndChange, table)
		}
		if err := x.execAll(ctx, drops...); err != nil {
			return err
		}
		return x.execAll(ctx, stmts...)
	}
	return x.execAll(ctx, append(drops, stmts...)...)
}

func (s *Builder) Drop(ctx context.Context, table string) error { return s.drop(ctx, table, false) }

func (s *Builder) DropIfExists(ctx context.Context, table string) error {
	return s.drop(ctx, table, true)
}

// drop drops one table, and on DuckDB the sequences its auto-increment
// columns drew from.
func (s *Builder) drop(ctx context.Context, table string, ifExists bool) error {
	if ds, ok, err := s.docStore(ctx); err != nil || ok {
		return thenRun(err, func() error { return s.docDrop(ctx, ds, table, ifExists) })
	}
	x, err := s.session(ctx)
	if err != nil {
		return err
	}
	if err := x.g.checkIdentifiers(table, table); err != nil {
		return err
	}
	stmts := []string{x.g.drop(table, ifExists)}
	if x.g.engine == engineDuckDB {
		seqs, err := x.duckdbSequenceDrops(ctx, []string{table})
		if err != nil {
			return err
		}
		stmts = append(stmts, seqs...)
	}
	return x.execAll(ctx, stmts...)
}

// DropColumns drops columns from table.
func (s *Builder) DropColumns(ctx context.Context, table, column string, more ...string) error {
	return s.Table(ctx, table, func(t *Blueprint) { t.DropColumn(column, more...) })
}

// Rename renames a table. The indexes, keys, checks and sequences named
// after the table whose names the engine keeps database-wide are renamed
// along with it, so that a new table can take the old name. DuckDB, which can rename
// neither sequences nor indexes, refuses a table that has them.
func (s *Builder) Rename(ctx context.Context, from, to string) error {
	if ds, ok, err := s.docStore(ctx); err != nil || ok {
		return thenRun(err, func() error { return docRefusal(ds, from, opRenameCollection, ds.RenameCollection(ctx, from, to)) })
	}
	x, err := s.session(ctx)
	if err != nil {
		return err
	}
	if err := x.g.checkIdentifiers(from, from, to); err != nil {
		return err
	}
	var owned []string
	switch x.g.engine {
	case enginePostgres:
		owned, err = x.postgresOwnedRenames(ctx, from, to)
	case engineSQLite:
		owned, err = x.sqliteOwnedRenames(ctx, from, to)
	case engineMySQL, engineMariaDB:
		owned, err = x.mysqlOwnedRenames(ctx, from, to)
	case engineDuckDB:
		err = x.duckdbRenameRefusal(ctx, from)
	}
	if err != nil {
		return err
	}
	return x.execAll(ctx, append([]string{x.g.rename(from, to)}, owned...)...)
}

func (s *Builder) HasTable(ctx context.Context, table string) (bool, error) {
	tables, err := s.Tables(ctx)
	return slices.Contains(tables, table), err
}

func (s *Builder) HasColumn(ctx context.Context, table, column string) (bool, error) {
	return s.HasColumns(ctx, table, column)
}

// HasColumns reports whether table has all columns.
func (s *Builder) HasColumns(ctx context.Context, table string, columns ...string) (bool, error) {
	cols, err := s.Columns(ctx, table)
	if err != nil {
		return false, err
	}
	for _, c := range columns {
		if !slices.Contains(cols, c) {
			return false, nil
		}
	}
	return true, nil
}

// WhenTableHasColumn alters table only if it has column.
func (s *Builder) WhenTableHasColumn(ctx context.Context, table, column string, fn func(*Blueprint)) error {
	ok, err := s.HasColumn(ctx, table, column)
	if err != nil || !ok {
		return err
	}
	return s.Table(ctx, table, fn)
}

// WhenTableDoesntHaveColumn alters table only if it lacks column.
func (s *Builder) WhenTableDoesntHaveColumn(ctx context.Context, table, column string, fn func(*Blueprint)) error {
	ok, err := s.HasColumn(ctx, table, column)
	if err != nil || ok {
		return err
	}
	return s.Table(ctx, table, fn)
}

// CreateDatabase creates a database on the connection's server
// (Schema::createDatabase); DropDatabaseIfExists drops one. SQLite and
// DuckDB databases are files, opened rather than created, so they refuse.
func (s *Builder) CreateDatabase(ctx context.Context, name string) error {
	x, err := s.serverDatabase(ctx, name, opCreateDatabase)
	if err != nil {
		return err
	}
	return x.exec(ctx, sqlCreateDatabase+x.g.quote(name))
}

func (s *Builder) DropDatabaseIfExists(ctx context.Context, name string) error {
	x, err := s.serverDatabase(ctx, name, opDropDatabase)
	if err != nil {
		return err
	}
	return x.exec(ctx, sqlDropDatabaseIfExists+x.g.quote(name))
}

func (s *Builder) serverDatabase(ctx context.Context, name, op string) (session, error) {
	if ds, ok, err := s.docStore(ctx); err != nil || ok {
		if err != nil {
			return session{}, err
		}
		return session{}, docUnsupported(ds, noName, op+wordSeparator+name, reasonDocDatabases)
	}
	x, err := s.session(ctx)
	if err != nil {
		return session{}, err
	}
	if x.g.engine == engineSQLite || x.g.engine == engineDuckDB {
		return session{}, x.g.unsupported(noName, op+wordSeparator+name, reasonFileDatabases)
	}
	return x, x.g.checkIdentifiers(noName, name)
}

// Views lists the views on the connection (Schema::getViews).
func (s *Builder) Views(ctx context.Context) ([]string, error) {
	x, err := s.sqlOnly(ctx, noName, opListViews)
	if err != nil {
		return nil, err
	}
	return x.views(ctx)
}

func (s *Builder) HasView(ctx context.Context, name string) (bool, error) {
	views, err := s.Views(ctx)
	return slices.Contains(views, name), err
}

// CreateView creates a view over a SELECT written in the engine's SQL.
func (s *Builder) CreateView(ctx context.Context, name, query string) error {
	x, err := s.sqlOnly(ctx, name, opCreateView)
	if err != nil {
		return err
	}
	if err := x.g.checkIdentifiers(name, name); err != nil {
		return err
	}
	return x.exec(ctx, sqlCreateView+x.g.quote(name)+sqltext.As+query)
}

func (s *Builder) DropView(ctx context.Context, name string) error {
	return s.dropView(ctx, name, noName)
}

func (s *Builder) DropViewIfExists(ctx context.Context, name string) error {
	return s.dropView(ctx, name, sqlIfExists)
}

func (s *Builder) dropView(ctx context.Context, name, ifExists string) error {
	x, err := s.sqlOnly(ctx, name, opDropView)
	if err != nil {
		return err
	}
	if err := x.g.checkIdentifiers(name, name); err != nil {
		return err
	}
	return x.exec(ctx, sqlDropView+ifExists+x.g.quote(name))
}

// DropAllViews drops every view on the connection (migrate:fresh
// --drop-views).
func (s *Builder) DropAllViews(ctx context.Context) error {
	x, err := s.sqlOnly(ctx, noName, opDropViews)
	if err != nil {
		return err
	}
	views, err := x.views(ctx)
	if err != nil || len(views) == emptyLen {
		return err
	}
	if x.g.engine == enginePostgres {
		return x.exec(ctx, sqlDropViewIfExists+x.g.list(views)+sqlCascade)
	}
	for _, v := range views {
		if err := x.exec(ctx, sqlDropViewIfExists+x.g.quote(v)); err != nil {
			return err
		}
	}
	return nil
}

// sqlOnly resolves a SQL connection for an operation document stores have
// no form of.
func (s *Builder) sqlOnly(ctx context.Context, table, op string) (session, error) {
	if ds, ok, err := s.docStore(ctx); err != nil || ok {
		if err != nil {
			return session{}, err
		}
		return session{}, docUnsupported(ds, table, op, reasonViewsAreSQL)
	}
	return s.session(ctx)
}

// DropAllTables drops every table on the connection (used by migrate:fresh):
// with CASCADE on Postgres, children first on DuckDB (which cannot disable
// foreign keys) along with its sequences, and with foreign key checks off
// on SQLite and MySQL. On a document store it drops every collection in
// the connection's database; Qdrant has no databases, so that is every
// collection on the server.
func (s *Builder) DropAllTables(ctx context.Context) error {
	if ds, ok, err := s.docStore(ctx); err != nil || ok {
		return thenRun(err, func() error {
			names, err := docCollections(ctx, ds)
			if err != nil {
				return err
			}
			for _, n := range names {
				if err := docRefusal(ds, n, opDropCollection, ds.DropCollection(ctx, n)); err != nil {
					return err
				}
			}
			return nil
		})
	}
	x, err := s.session(ctx)
	if err != nil {
		return err
	}
	tables, err := x.tables(ctx)
	if err != nil || len(tables) == emptyLen {
		return err
	}
	switch x.g.engine {
	case enginePostgres:
		return x.exec(ctx, sqlDropTableIfExists+x.g.list(tables)+sqlCascade)
	case engineDuckDB:
		ordered, err := x.duckdbDropOrder(ctx, tables)
		if err != nil {
			return err
		}
		seqs, err := x.duckdbSequenceDrops(ctx, tables)
		if err != nil {
			return err
		}
		return x.execAll(ctx, append(x.dropEach(ordered), seqs...)...)
	case engineClickHouse:
		return x.exec(ctx, x.dropEach(tables)...)
	}
	return s.WithoutForeignKeyConstraints(ctx, func(ctx context.Context) error {
		return s.run(ctx, func(grammar) ([]string, error) { return x.dropEach(tables), nil })
	})
}

func (x session) dropEach(tables []string) []string {
	stmts := make([]string, len(tables))
	for i, t := range tables {
		stmts[i] = x.g.drop(t, true)
	}
	return stmts
}

// WithoutForeignKeyConstraints runs fn with foreign key checks off.
//
// On SQLite and MySQL/MariaDB the checks are a per-connection setting: fn
// runs on one connection held for its duration (the transaction's, when ctx
// carries one), schema operations and orm queries on fn's ctx use it, and
// the previous setting is restored before the connection goes back to the
// pool; a connection whose setting cannot be restored is closed instead.
// SQLite ignores the setting inside a transaction, so enabled checks there
// are an error. Document stores have no foreign keys and run fn as is.
//
// On Postgres fn runs in a transaction with SET CONSTRAINTS ALL DEFERRED,
// which defers DEFERRABLE constraints until fn returns; constraints declared
// without Deferrable() are still checked per statement. DuckDB cannot
// disable foreign keys, and ClickHouse has none.
func (s *Builder) WithoutForeignKeyConstraints(ctx context.Context, fn func(ctx context.Context) error) error {
	if _, ok, err := s.docStore(ctx); err != nil || ok {
		return thenRun(err, func() error { return fn(ctx) })
	}
	x, err := s.session(ctx)
	if err != nil {
		return err
	}
	switch x.g.engine {
	case engineClickHouse:
		return fn(ctx)
	case engineDuckDB:
		return x.g.unsupported(noName, opDisableForeignChecks, reasonDuckDBForeignKey)
	case enginePostgres:
		return x.withDeferredConstraints(ctx, s, fn)
	}
	if x.pretend != nil {
		return errors.Join(x.exec(ctx, x.g.foreignKeyChecks(false)), fn(ctx), x.exec(ctx, x.g.foreignKeyChecks(true)))
	}
	return s.pinned(ctx, func(ctx context.Context, x session) (bool, error) {
		on, err := x.foreignKeysOn(ctx)
		if err != nil || !on {
			return true, errors.Join(err, fn(ctx))
		}
		if _, inTx := x.db.(*sql.Tx); inTx && x.g.engine == engineSQLite {
			return true, fmt.Errorf(errFmtSQLiteForeignKeysInTx, x.name)
		}
		if err := x.exec(ctx, x.g.foreignKeyChecks(false)); err != nil {
			return false, err
		}
		err = fn(ctx)
		if rerr := x.exec(ctx, x.g.foreignKeyChecks(true)); rerr != nil {
			return false, errors.Join(err, fmt.Errorf(errFmtReenableForeignKeys, x.name, rerr))
		}
		return true, err
	})
}

func (x session) withDeferredConstraints(ctx context.Context, s *Builder, fn func(ctx context.Context) error) error {
	if x.pretend != nil {
		return errors.Join(x.exec(ctx, sqlDeferConstraints), fn(ctx), x.exec(ctx, sqlImmediateConstraints))
	}
	return orm.TransactionOn(ctx, s.conn, func(ctx context.Context) error {
		x, err := s.session(ctx)
		if err != nil {
			return err
		}
		if err := x.exec(ctx, sqlDeferConstraints); err != nil {
			return err
		}
		if err := fn(ctx); err != nil {
			return err
		}
		return x.exec(ctx, sqlImmediateConstraints)
	})
}

// foreignKeysOn reads the session's foreign key enforcement on SQLite and MySQL.
func (x session) foreignKeysOn(ctx context.Context) (bool, error) {
	q := sqlMySQLForeignKeyChecks
	if x.g.engine == engineSQLite {
		q = sqlSQLiteForeignKeys
	}
	var on bool
	err := x.query(ctx, q, nil, func(r *sql.Rows) error { return r.Scan(&on) })
	if err != nil {
		return false, fmt.Errorf(errFmtReadForeignKeys, x.name, err)
	}
	return on, nil
}

// DriverName returns the connection's dialect name: "sqlite", "postgres",
// "mysql", "mariadb", "duckdb" or "clickhouse" (getDriverName()),
// for migrations that differ per engine.
func (s *Builder) DriverName(ctx context.Context) (string, error) {
	if ds, ok, err := s.docStore(ctx); err != nil || ok {
		if err != nil {
			return noName, err
		}
		return ds.Engine(), nil
	}
	c, err := orm.Connection(ctx, s.conn)
	if err != nil {
		return noName, err
	}
	if c.Dialect == nil {
		return noName, s.notSQL()
	}
	return c.Dialect.Name(), nil
}

// Pretend returns a builder that records SQL instead of executing it, and
// a function returning what was recorded. Introspection (SQLite rebuilds,
// DuckDB sequence drops, Postgres renames) still reads the database.
func (s *Builder) Pretend() (*Builder, func() []string) {
	var log []string
	return &Builder{conn: s.conn, pretend: &log}, func() []string { return log }
}

// session is a resolved connection: the handle statements run on, the
// grammar compiling them, and the log statements go to in pretend mode.
type session struct {
	name    string
	db      orm.DB
	dialect orm.Dialect
	g       grammar
	pretend *[]string
}

// session resolves the builder's connection, the single point every schema
// and migrator operation goes through.
func (s *Builder) session(ctx context.Context) (session, error) {
	c, err := orm.Connection(ctx, s.conn)
	if err != nil {
		return session{}, fmt.Errorf(errFmtResolveConnection, s.conn, err)
	}
	if c.Doc != nil || c.Dialect == nil {
		return session{}, s.notSQL()
	}
	g, err := grammarFor(c.Dialect.Name())
	if err != nil {
		return session{}, err
	}
	x := session{name: s.conn, db: c.DB, dialect: c.Dialect, g: g, pretend: s.pretend}
	if x.db == nil && x.pretend == nil {
		return session{}, fmt.Errorf(errFmtNoDatabaseHandle, s.conn)
	}
	if g.mysqlFamily() && x.db != nil {
		err := x.query(ctx, sqlMySQLNoBackslashEscapes, nil, func(r *sql.Rows) error {
			return r.Scan(&x.g.noBackslashEscapes)
		})
		if err != nil {
			return session{}, fmt.Errorf(errFmtReadSQLMode, s.conn, err)
		}
	}
	return x, nil
}

func (s *Builder) notSQL() error {
	return fmt.Errorf(errFmtNoSQLDialect, s.conn)
}

// pinned runs fn on a single connection: the transaction's or held one's
// when ctx carries it, otherwise one taken from the pool for fn's duration
// and visible to schema operations on fn's ctx. fn reports whether the
// connection may go back to the pool; one that may not is closed.
func (s *Builder) pinned(ctx context.Context, fn func(ctx context.Context, x session) (reusable bool, err error)) error {
	x, err := s.session(ctx)
	if err != nil {
		return err
	}
	switch x.db.(type) {
	case *sql.Tx, *sql.Conn:
		_, err := fn(ctx, x)
		return err
	}
	pool, ok := x.db.(interface {
		Conn(ctx context.Context) (*sql.Conn, error)
	})
	if !ok {
		return fmt.Errorf(errFmtNoSingleConnection, s.conn, x.db)
	}
	conn, err := pool.Conn(ctx)
	if err != nil {
		return fmt.Errorf(errFmtTakeConnection, s.conn, err)
	}
	x.db = conn
	reusable, err := fn(orm.WithConn(ctx, s.conn, conn), x)
	if reusable {
		return errors.Join(err, conn.Close())
	}
	if derr := conn.Raw(func(any) error { return sqldriver.ErrBadConn }); !errors.Is(derr, sqldriver.ErrBadConn) {
		err = errors.Join(err, fmt.Errorf(errFmtDiscardConnection, s.conn, derr))
	}
	return err
}

func (s *Builder) run(ctx context.Context, compile func(grammar) ([]string, error)) error {
	x, err := s.session(ctx)
	if err != nil {
		return err
	}
	stmts, err := compile(x.g)
	if err != nil {
		return err
	}
	return x.execAll(ctx, stmts...)
}

// execAll runs the statements one blueprint compiled. On engines with
// transactional DDL they run in a transaction (a savepoint on a held
// connection), so a failing statement leaves the table as it was.
func (x session) execAll(ctx context.Context, stmts ...string) error {
	if len(stmts) < minTransactionalStatements || x.pretend != nil || !x.g.transactionalDDL() {
		return x.exec(ctx, stmts...)
	}
	switch x.db.(type) {
	case *sql.Tx:
		return x.exec(ctx, stmts...)
	case *sql.Conn:
		return x.savepoint(ctx, func() error { return x.exec(ctx, stmts...) })
	}
	return orm.TransactionOn(ctx, x.name, func(ctx context.Context) error {
		c, err := orm.Connection(ctx, x.name)
		if err != nil {
			return err
		}
		tx := x
		tx.db = c.DB
		return tx.exec(ctx, stmts...)
	})
}

func (x session) exec(ctx context.Context, stmts ...string) error {
	for _, stmt := range stmts {
		if err := x.execArgs(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

// execArgs runs one statement, or records it in pretend mode.
func (x session) execArgs(ctx context.Context, stmt string, args ...any) error {
	if x.pretend != nil {
		*x.pretend = append(*x.pretend, stmt)
		return nil
	}
	start := time.Now()
	_, err := x.db.ExecContext(ctx, stmt, args...)
	orm.Emit(orm.QueryEvent{Connection: x.name, SQL: stmt, Args: args, Duration: time.Since(start), Err: err})
	if err != nil {
		return &orm.QueryError{Err: err, SQL: stmt}
	}
	return nil
}

// query runs a read on the session's handle and calls each for every row.
func (x session) query(ctx context.Context, q string, args []any, each func(*sql.Rows) error) error {
	if x.db == nil {
		return fmt.Errorf(errFmtNoReadHandle, x.name)
	}
	rows, err := x.db.QueryContext(ctx, q, args...)
	if err != nil {
		return &orm.QueryError{Err: err, SQL: q}
	}
	defer closeRows(rows)
	for rows.Next() {
		if err := each(rows); err != nil {
			return fmt.Errorf(errFmtReadRows, q, err)
		}
	}
	return rows.Err()
}
