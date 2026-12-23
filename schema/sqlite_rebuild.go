package schema

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/stubbedev/storm/internal/sqltext"
)

const (
	errFmtPretendAfterRename = "schema: sqlite cannot pretend to rebuild table %s after renaming its columns: the rebuild reads the renamed table from the database; rename in a separate Table call"
	errFmtRebuildInTx        = "schema: sqlite cannot rebuild table %s inside a transaction while foreign keys are enforced: PRAGMA foreign_keys is ignored there, and dropping the old table would fire ON DELETE actions on rows referencing it; run the migration with NoTransaction"
	errFmtReenableFKs        = "schema: re-enabling foreign keys on connection %q: %w"
	errFmtFKViolation        = "%s rowid %d references a missing %s row"
	errFmtRebuildBreaksFKs   = "schema: sqlite: rebuilding table %s would break %d foreign key(s): %s"
	errFmtNoTable            = "schema: sqlite cannot rebuild table %s: it does not exist%s"
	errFmtNoDefinition       = "schema: sqlite: no definition for column %s.%s in %q"
	errFmtReadTriggers       = "schema: sqlite: reading the triggers of %s: %w"
	errFmtReadLegacyAlter    = "schema: sqlite: reading legacy_alter_table: %w"
	errFmtNotFoundInSQL      = "schema: sqlite: cannot find %s in %q"
	errFmtRenameIndex        = "schema: sqlite: renaming index %s with table %s: %w"
	errFmtMissing            = "schema: sqlite: table %s has no %s %s"
	errFmtColumnExists       = "schema: sqlite: table %s already has a column %s"
	errFmtWhileRebuilding    = "schema: sqlite: cannot %s while rebuilding table %s"
	errFmtInlineKey          = "schema: sqlite: table %s cannot take the primary key (%s): column %s is declared as its key; DropPrimary first"
	reasonPretendMissing     = " (pretend mode reads the live database, where an earlier pending statement has not created it)"
	violationSeparator       = "; "
)

const (
	sqliteForeignKeyCheck   = "PRAGMA foreign_key_check"
	sqliteLegacyAlterTable  = "PRAGMA legacy_alter_table"
	sqliteColumnsXInfoQuery = "SELECT name, hidden IN (2, 3) FROM pragma_table_xinfo(?) ORDER BY cid"
	sqliteIndexSQLQuery     = "SELECT name, sql FROM sqlite_master WHERE type = 'index' AND tbl_name = ? AND sql IS NOT NULL ORDER BY name"
	sqliteTriggerSQLQuery   = "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND tbl_name = ? AND sql IS NOT NULL ORDER BY name"
	sqliteRebuildPrefix     = "__temp__"
	sqliteSequenceCopy      = ", seq FROM sqlite_sequence WHERE name = "
	sqlSelect               = " SELECT "
	sqliteCreateTable       = "CREATE TABLE "
	sqliteDropTable         = "DROP TABLE "
	sqliteRenameTo          = " RENAME TO "
	sqliteDropIndex         = "DROP INDEX "
	sqliteKeywordConstraint = "CONSTRAINT"
	sqliteKeywordPrimary    = "PRIMARY"
	sqliteKeywordForeign    = "FOREIGN"
	sqliteKeywordCheck      = "CHECK"
	sqliteKeywordUnique     = "UNIQUE"
)

// rebuildSQLite applies alterations SQLite's ALTER TABLE cannot express —
// changing columns, adding or dropping primary and foreign keys, renaming
// indexes — by recreating the table, as Laravel does:
//
//	ALTER TABLE t RENAME COLUMN ...   (SQLite rewrites CHECKs, generated columns, indexes)
//	CREATE TABLE __temp__t (...new definition...)
//	INSERT INTO __temp__t (...) SELECT ... FROM t
//	DROP TABLE t
//	ALTER TABLE __temp__t RENAME TO t
//	recreate indexes
//
// It runs atomically in a savepoint on one connection, with foreign key
// enforcement off so dropping the old table fires no ON DELETE actions, and
// checks the table's foreign keys before committing. SQLite cannot turn
// enforcement off inside a transaction, so a rebuild inside one with
// enforcement on is refused.
func (s *Builder) rebuildSQLite(ctx context.Context, x session, bp *Blueprint) error {
	renames, rest := splitRenames(bp.commands)
	if x.pretend != nil {
		if len(renames) > emptyLen {
			return fmt.Errorf(errFmtPretendAfterRename, bp.table)
		}
		stmts, err := x.planRebuild(ctx, bp, rest)
		if err != nil {
			return err
		}
		return x.exec(ctx, stmts...)
	}
	return s.pinned(ctx, func(ctx context.Context, x session) (bool, error) {
		on, err := x.foreignKeysOn(ctx)
		if err != nil {
			return true, err
		}
		if _, inTx := x.db.(*sql.Tx); inTx && on {
			return true, fmt.Errorf(errFmtRebuildInTx, bp.table)
		}
		if on {
			if err := x.exec(ctx, x.g.foreignKeyChecks(false)); err != nil {
				return false, err
			}
		}
		err = x.savepoint(ctx, func() error {
			for _, cmd := range renames {
				stmts, err := x.g.alterCommand(bp.table, cmd)
				if err != nil {
					return err
				}
				if err := x.exec(ctx, stmts...); err != nil {
					return err
				}
			}
			stmts, err := x.planRebuild(ctx, bp, rest)
			if err != nil {
				return err
			}
			if err := x.exec(ctx, stmts...); err != nil {
				return err
			}
			if on {
				return x.sqliteForeignKeyViolations(ctx, bp.table)
			}
			return nil
		})
		if on {
			if rerr := x.exec(ctx, x.g.foreignKeyChecks(true)); rerr != nil {
				return false, errors.Join(err, fmt.Errorf(errFmtReenableFKs, x.name, rerr))
			}
		}
		return true, err
	})
}

func splitRenames(cmds []*command) (renames, rest []*command) {
	for _, cmd := range cmds {
		if cmd.kind == cmdRenameColumn {
			renames = append(renames, cmd)
		} else {
			rest = append(rest, cmd)
		}
	}
	return renames, rest
}

// savepoint runs fn atomically; outside a transaction the savepoint is the
// transaction.
func (x session) savepoint(ctx context.Context, fn func() error) error {
	const name = "storm_rebuild"
	if err := x.exec(ctx, sqltext.Savepoint+name); err != nil {
		return err
	}
	if err := fn(); err != nil {
		return errors.Join(err, x.exec(ctx, sqltext.RollbackToSavepoint+name, sqltext.ReleaseSavepoint+name))
	}
	return x.exec(ctx, sqltext.ReleaseSavepoint+name)
}

// sqliteForeignKeyViolations fails when rows of table, or rows referencing
// it, break a foreign key.
func (x session) sqliteForeignKeyViolations(ctx context.Context, table string) error {
	var found []string
	err := x.query(ctx, sqliteForeignKeyCheck, nil, func(r *sql.Rows) error {
		var child, parent string
		var rowid sql.NullInt64
		var fkid int
		if err := r.Scan(&child, &rowid, &parent, &fkid); err != nil {
			return err
		}
		if child == table || parent == table {
			found = append(found, fmt.Sprintf(errFmtFKViolation, child, rowid.Int64, parent))
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(found) > emptyLen {
		return fmt.Errorf(errFmtRebuildBreaksFKs, table, len(found), strings.Join(found, violationSeparator))
	}
	return nil
}

// sqliteTable is the part of an existing table a rebuild carries over.
type sqliteTable struct {
	columns     []sqliteColumn
	pk          []string
	indexes     []sqliteIndex
	fks         []*Foreign
	constraints []string
	autoinc     bool
	// triggers holds the CREATE TRIGGER statements that dropping the old
	// table drops with it.
	triggers []string
	// legacyAlter is the connection's legacy_alter_table setting; with it
	// off, renaming the new table into place would check every view
	// against a schema in which the table is missing.
	legacyAlter bool
}

type sqliteColumn struct {
	name, def string
	existing  bool
	generated bool
}

type sqliteIndex struct {
	name, sql string
	cols      []string
}

// planRebuild reads table from the database and compiles the rebuild
// statements for cmds.
func (x session) planRebuild(ctx context.Context, bp *Blueprint, cmds []*command) ([]string, error) {
	t, err := x.sqliteTable(ctx, bp.table)
	if err != nil {
		return nil, err
	}
	return x.g.planSQLiteRebuild(bp, cmds, t)
}

func (x session) sqliteTable(ctx context.Context, table string) (sqliteTable, error) {
	create, found, err := x.sqliteCreateSQL(ctx, table)
	if err != nil {
		return sqliteTable{}, err
	}
	if !found {
		reason := noValue
		if x.pretend != nil {
			reason = reasonPretendMissing
		}
		return sqliteTable{}, fmt.Errorf(errFmtNoTable, table, reason)
	}
	parsed := parseCreate(create)
	defs := parsed.defs
	t := sqliteTable{constraints: parsed.constraints}
	err = x.query(ctx, sqliteColumnsXInfoQuery, []any{table}, func(r *sql.Rows) error {
		var c sqliteColumn
		if err := r.Scan(&c.name, &c.generated); err != nil {
			return err
		}
		def, ok := defs[c.name]
		if !ok {
			return fmt.Errorf(errFmtNoDefinition, table, c.name, create)
		}
		c.def, c.existing = def, true
		t.columns = append(t.columns, c)
		return nil
	})
	if err != nil {
		return sqliteTable{}, err
	}
	if t.pk, err = x.sqlitePrimaryKey(ctx, table); err != nil {
		return sqliteTable{}, err
	}
	infos, err := x.indexes(ctx, table)
	if err != nil {
		return sqliteTable{}, err
	}
	err = x.query(ctx, sqliteIndexSQLQuery,
		[]any{table}, func(r *sql.Rows) error {
			var ix sqliteIndex
			if err := r.Scan(&ix.name, &ix.sql); err != nil {
				return err
			}
			if i := slices.IndexFunc(infos, func(info IndexInfo) bool { return info.Name == ix.name }); i != notFound {
				ix.cols = infos[i].Columns
			}
			t.indexes = append(t.indexes, ix)
			return nil
		})
	if err != nil {
		return sqliteTable{}, err
	}
	fkInfos, err := x.foreignKeys(ctx, table)
	if err != nil {
		return sqliteTable{}, err
	}
	for _, f := range fkInfos {
		fk := &Foreign{Name: f.Name, Columns: f.Columns, RefTable: f.ForeignTable, RefColumns: f.ForeignColumns}
		if f.OnDelete != actionNoAction {
			fk.OnDel = f.OnDelete
		}
		if f.OnUpdate != actionNoAction {
			fk.OnUpd = f.OnUpdate
		}
		t.fks = append(t.fks, fk)
	}
	t.autoinc = slices.ContainsFunc(t.columns, func(c sqliteColumn) bool { return autoincrementDef(c.def) })
	err = x.query(ctx, sqliteTriggerSQLQuery, []any{table}, func(r *sql.Rows) error {
		var trigger string
		if err := r.Scan(&trigger); err != nil {
			return err
		}
		t.triggers = append(t.triggers, trigger)
		return nil
	})
	if err != nil {
		return sqliteTable{}, fmt.Errorf(errFmtReadTriggers, table, err)
	}
	err = x.query(ctx, sqliteLegacyAlterTable, nil, func(r *sql.Rows) error { return r.Scan(&t.legacyAlter) })
	if err != nil {
		return sqliteTable{}, fmt.Errorf(errFmtReadLegacyAlter, err)
	}
	return t, nil
}

const firstMention = 1

// renameInSQL replaces the first mention of identifier from, quoted or
// bare, in an SQLite statement, failing when it names it in neither form.
func (g grammar) renameInSQL(stmt, from, to string) (string, error) {
	text := strings.Replace(stmt, g.quote(from), g.quote(to), firstMention)
	if text == stmt {
		text = strings.Replace(text, sqltext.Space+from+sqltext.Space, sqltext.Space+g.quote(to)+sqltext.Space, firstMention)
	}
	if text == stmt {
		return noSQL, fmt.Errorf(errFmtNotFoundInSQL, from, stmt)
	}
	return text, nil
}

// sqliteOwnedRenames renames the indexes of table from named after it;
// SQLite index names are global, so the old names would block a new table
// called from. Constraint names are local to their table and stay.
func (x session) sqliteOwnedRenames(ctx context.Context, from, to string) ([]string, error) {
	var stmts []string
	err := x.query(ctx, sqliteIndexSQLQuery,
		[]any{from}, func(r *sql.Rows) error {
			var name, create string
			if err := r.Scan(&name, &create); err != nil {
				return err
			}
			renamed, ok := renamedOwned(name, from, to)
			if !ok {
				return nil
			}
			text, err := x.g.renameInSQL(create, name, renamed)
			if err == nil {
				text, err = x.g.renameInSQL(text, from, to)
			}
			if err != nil {
				return fmt.Errorf(errFmtRenameIndex, name, from, err)
			}
			stmts = append(stmts, sqliteDropIndex+x.g.quote(name), text)
			return nil
		})
	return stmts, err
}

func autoincrementDef(def string) bool {
	return strings.Contains(strings.ToUpper(def), sqlAutoinc)
}

func inlinePrimaryKey(def string) bool {
	_, rest := splitName(def)
	return strings.Contains(strings.ToUpper(rest), sqlitePrimaryKeyClause)
}

const (
	missingColumn     = "column"
	missingPrimaryKey = "primary key"
	missingForeignKey = "foreign key"
	missingIndex      = "index"
	toChange          = " to change"
	toDrop            = "to drop"
	toRename          = " to rename"
	primaryKeySlot    = 1
)

// planSQLiteRebuild applies cmds and bp's column definitions to the
// existing table t and compiles the rebuild. Every name the blueprint
// targets must exist.
func (g grammar) planSQLiteRebuild(bp *Blueprint, cmds []*command, t sqliteTable) ([]string, error) {
	table := bp.table
	cols, pk, indexes, fks := t.columns, t.pk, t.indexes, t.fks
	find := func(name string) int {
		return slices.IndexFunc(cols, func(c sqliteColumn) bool { return c.name == name })
	}
	missing := func(what, name string) error {
		return fmt.Errorf(errFmtMissing, table, what, name)
	}
	for _, c := range bp.columns {
		def, err := g.column(c)
		if err != nil {
			return nil, err
		}
		i := find(c.Name)
		switch {
		case c.Changed && i == notFound:
			return nil, missing(missingColumn, c.Name+toChange)
		case c.Changed:
			cols[i].def, cols[i].generated = def, c.StoredExpr != noValue || c.VirtualExpr != noValue
		case i != notFound:
			return nil, fmt.Errorf(errFmtColumnExists, table, c.Name)
		default:
			cols = append(cols, sqliteColumn{name: c.Name, def: def, generated: c.StoredExpr != noValue || c.VirtualExpr != noValue})
		}
		if c.IsAutoIncrement {
			pk = []string{c.Name}
		}
	}
	var newIndexes []string
	for _, cmd := range cmds {
		switch cmd.kind {
		case cmdDropColumn:
			for _, name := range cmd.columns {
				i := find(name)
				if i == notFound {
					return nil, missing(missingColumn, name+sqltext.Space+toDrop)
				}
				cols = slices.Delete(cols, i, i+deleteSpan)
				indexes = slices.DeleteFunc(indexes, func(ix sqliteIndex) bool { return slices.Contains(ix.cols, name) })
				fks = slices.DeleteFunc(fks, func(f *Foreign) bool { return slices.Contains(f.Columns, name) })
				pk = slices.DeleteFunc(pk, func(c string) bool { return c == name })
			}
		case cmdPrimary:
			pk = cmd.columns
		case cmdDropPrimary:
			if len(pk) == emptyLen {
				return nil, missing(missingPrimaryKey, toDrop)
			}
			pk = nil
			for i := range cols {
				cols[i].def = strings.Replace(cols[i].def, sqliteAutoincrementKey, noSQL, firstMention)
			}
		case cmdForeign:
			fks = append(fks, cmd.foreign)
		case cmdDropForeign:
			n := len(fks)
			fks = slices.DeleteFunc(fks, func(f *Foreign) bool { return f.Name == cmd.index.IndexName })
			if len(fks) == n {
				return nil, missing(missingForeignKey, cmd.index.IndexName)
			}
		case cmdUnique, cmdIndex, cmdFullText, cmdSpatial, cmdHnsw:
			stmt, err := g.createIndex(table, cmd, false)
			if err != nil {
				return nil, err
			}
			newIndexes = append(newIndexes, stmt)
		case cmdDropIndex:
			n := len(indexes)
			indexes = slices.DeleteFunc(indexes, func(ix sqliteIndex) bool { return ix.name == cmd.index.IndexName })
			if len(indexes) == n {
				return nil, missing(missingIndex, cmd.index.IndexName)
			}
		case cmdRenameIndex:
			i := slices.IndexFunc(indexes, func(ix sqliteIndex) bool { return ix.name == cmd.from })
			if i == notFound {
				return nil, missing(missingIndex, cmd.from+toRename)
			}
			text, err := g.renameInSQL(indexes[i].sql, cmd.from, cmd.to)
			if err != nil {
				return nil, err
			}
			indexes[i].sql, indexes[i].name = text, cmd.to
		default:
			return nil, fmt.Errorf(errFmtWhileRebuilding, cmd.kind, table)
		}
	}

	tmp := sqliteRebuildPrefix + table
	defs := make([]string, emptyLen, len(cols)+len(fks)+len(t.constraints)+primaryKeySlot)
	autoinc, inlinePK := false, noValue
	for _, c := range cols {
		defs = append(defs, c.def)
		autoinc = autoinc || autoincrementDef(c.def)
		if inlinePrimaryKey(c.def) {
			inlinePK = c.name
		}
	}
	switch {
	case inlinePK != noValue && len(pk) > emptyLen && !slices.Equal(pk, []string{inlinePK}):
		return nil, fmt.Errorf(errFmtInlineKey, table, strings.Join(pk, sqltext.ListSeparator), inlinePK)
	case len(pk) > emptyLen && inlinePK == noValue:
		defs = append(defs, sqlitePrimaryKeyClause+listOpen+g.list(pk)+sqltext.CloseParen)
	}
	for _, f := range fks {
		def, err := g.foreign(table, f)
		if err != nil {
			return nil, err
		}
		defs = append(defs, def)
	}
	defs = append(defs, t.constraints...)
	var from, to []string
	for _, c := range cols {
		if c.existing && !c.generated {
			from, to = append(from, g.quote(c.name)), append(to, g.quote(c.name))
		}
	}
	stmts := []string{
		sqliteCreateTable + g.quote(tmp) + listOpen + strings.Join(defs, sqltext.ListSeparator) + sqltext.CloseParen,
		sqltext.InsertInto + g.quote(tmp) + listOpen + strings.Join(to, sqltext.ListSeparator) + sqltext.CloseParen + sqlSelect + strings.Join(from, sqltext.ListSeparator) + sqltext.From + g.quote(table),
	}
	if autoinc && t.autoinc {
		stmts = append(stmts,
			sqltext.ResetSQLiteSequence+g.literal(tmp),
			sqliteSequenceInsert+g.literal(tmp)+sqliteSequenceCopy+g.literal(table))
	}
	stmts = append(stmts, sqliteDropTable+g.quote(table))
	rename := sqltext.AlterTable + g.quote(tmp) + sqliteRenameTo + g.quote(table)
	if t.legacyAlter {
		stmts = append(stmts, rename)
	} else {
		stmts = append(stmts, sqliteLegacyAlterTable+sqltext.Equals+pragmaOn, rename, sqliteLegacyAlterTable+sqltext.Equals+pragmaOff)
	}
	for _, ix := range indexes {
		stmts = append(stmts, ix.sql)
	}
	stmts = append(stmts, newIndexes...)
	return append(stmts, t.triggers...), nil
}

// sqliteCreate is what a stored CREATE TABLE statement holds beyond
// SQLite's pragmas: each column's full definition, keyed by name, with the
// CHECK, GENERATED, COLLATE and other clauses the pragmas don't report;
// the CHECK and UNIQUE table constraints verbatim; and the names of named
// foreign keys, keyed by their comma-joined columns. Primary and foreign
// keys themselves are read from the pragmas.
type sqliteCreate struct {
	defs        map[string]string
	constraints []string
	fkNames     map[string]string
}

const (
	openParenByte     = '('
	closeParenByte    = ')'
	listSeparatorByte = ','
	noQuote           = 0
	topLevel          = 0
	nextByte          = 1
	identifierOpeners = string(sqltext.DoubleQuote) + string(sqltext.Backtick) + string(sqltext.OpenBracket)
	nameTerminators   = sqltext.Space + tab + string(sqltext.Newline) + sqltext.OpenParen
)

func parseCreate(create string) sqliteCreate {
	c := sqliteCreate{defs: map[string]string{}, fkNames: map[string]string{}}
	open, end := strings.IndexByte(create, openParenByte), strings.LastIndexByte(create, closeParenByte)
	if open == notFound || end <= open {
		return c
	}
	for _, part := range splitTopLevel(create[open+nextByte : end]) {
		part = strings.TrimSpace(part)
		if part == noValue {
			continue
		}
		name, rest := splitName(part)
		if strings.IndexByte(identifierOpeners, part[firstByte]) != notFound {
			c.defs[name] = part
			continue
		}
		kind, constraint := strings.ToUpper(name), noValue
		if kind == sqliteKeywordConstraint {
			constraint, rest = splitName(rest)
			name, rest = splitName(rest)
			kind = strings.ToUpper(name)
		}
		switch kind {
		case sqliteKeywordPrimary:
		case sqliteKeywordForeign:
			if constraint != noValue {
				_, cols := splitName(rest)
				c.fkNames[strings.Join(identifierList(cols), columnSeparator)] = constraint
			}
		case sqliteKeywordCheck, sqliteKeywordUnique:
			c.constraints = append(c.constraints, part)
		default:
			c.defs[name] = part
		}
	}
	return c
}

// identifierList reads the identifiers of the parenthesised list s starts
// with: ("a", "b") REFERENCES ... gives [a b].
func identifierList(s string) []string {
	s = strings.TrimSpace(s)
	if !strings.HasPrefix(s, sqltext.OpenParen) {
		return nil
	}
	inner := s[len(sqltext.OpenParen):]
	eachTopLevel(inner, func(i int, c byte) bool {
		if c == closeParenByte {
			inner = inner[:i]
			return false
		}
		return true
	})
	var names []string
	for _, part := range splitTopLevel(inner) {
		name, _ := splitName(part)
		names = append(names, name)
	}
	return names
}

// splitTopLevel splits on commas outside parentheses and quotes.
func splitTopLevel(s string) []string {
	var parts []string
	start := firstByte
	eachTopLevel(s, func(i int, c byte) bool {
		if c == listSeparatorByte {
			parts = append(parts, s[start:i])
			start = i + nextByte
		}
		return true
	})
	return append(parts, s[start:])
}

// eachTopLevel calls fn with each byte of s outside quotes and nested
// parentheses (an unmatched closing parenthesis included) until fn
// returns false.
func eachTopLevel(s string, fn func(i int, c byte) bool) {
	depth := topLevel
	var quote byte
	for i := range len(s) {
		c := s[i]
		switch {
		case quote != noQuote:
			if c == quote {
				quote = noQuote
			}
		case c == sqltext.DoubleQuote || c == sqltext.SingleQuote || c == sqltext.Backtick:
			quote = c
		case c == sqltext.OpenBracket:
			quote = sqltext.CloseBracket
		case c == openParenByte:
			depth++
		case c == closeParenByte && depth > topLevel:
			depth--
		case depth == topLevel && !fn(i, c):
			return
		}
	}
}

// splitName returns the (unquoted) leading identifier of a definition and the rest.
func splitName(def string) (name, rest string) {
	def = strings.TrimSpace(def)
	if def == noValue {
		return noValue, noValue
	}
	closer := map[byte]byte{sqltext.DoubleQuote: sqltext.DoubleQuote, sqltext.Backtick: sqltext.Backtick, sqltext.OpenBracket: sqltext.CloseBracket}[def[firstByte]]
	if closer == noQuote {
		i := strings.IndexAny(def, nameTerminators)
		if i == notFound {
			return def, noValue
		}
		return def[:i], def[i:]
	}
	for i := quoteLen; i < len(def); i++ {
		if def[i] == closer {
			if closer == sqltext.DoubleQuote && i+nextByte < len(def) && def[i+nextByte] == sqltext.DoubleQuote {
				i++
				continue
			}
			return strings.ReplaceAll(def[quoteLen:i], sqltext.EscapedDoubleQuote, string(sqltext.DoubleQuote)), def[i+nextByte:]
		}
	}
	return def, noValue
}
