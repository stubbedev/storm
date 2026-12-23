package orm

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/stubbedev/storm/internal/sqltext"
)

const (
	mutatedKeysAlias      = "mutated_keys"
	methodInsert          = "insert"
	docVerbTruncate       = "truncate "
	sqliteNoSequenceTable = "no such table: sqlite_sequence"

	bitsPerByte        = 8
	uint64Size         = 8
	uint64Bits         = uint64Size * bitsPerByte
	unixMillisSize     = 6
	unixMillisShift    = (uint64Size - unixMillisSize) * bitsPerByte
	ulidTextSize       = 26
	base32Bits         = 5
	uuidVersionMask    = 0x0f
	uuidVersion7       = 0x70
	uuidVariantMask    = 0x3f
	uuidVariantRFC9562 = 0x80

	errCreateExisting        = "orm: Create called on a model that already exists; use Save"
	errFmtInsertInto         = "orm: insert into %s: %w"
	errNoReturnedKey         = "RETURNING gave no key"
	errDeleteWithoutKey      = "orm: cannot delete a model without a primary key"
	errFmtNoColumnsToSet     = "orm: update on %s: no columns to set"
	errFmtLimitedMutationKey = "orm: a limited update or delete on %s needs a primary key"
	errFmtNoAutoIncrementKey = "orm: table %s has no auto-increment primary key"
	errFmtKeyAlreadySet      = "orm: InsertGetID called with a key already set on %s"
)

// now is the timestamp the table maintains its created, updated and
// deleted columns with: UTC, at TimePrecision fractional second digits
// (whole seconds by default, like Laravel's date format).
func (t *Table[M, K]) now() time.Time {
	unit := time.Second
	for range t.TimePrecision {
		unit /= decimalBase
	}
	return time.Now().UTC().Truncate(unit)
}

// ---------------------------------------------------------------------------
// Single-model writes (fire events, maintain timestamps and dirty state)
// ---------------------------------------------------------------------------

func (s Session[M, K]) Create(m *M) error {
	t, ctx := s.t, s.context()
	return t.Query().WithContext(ctx).Create(m)
}

func (s Session[M, K]) Save(m *M) error {
	t, ctx := s.t, s.context()
	return t.Query().WithContext(ctx).Save(m)
}

func (s Session[M, K]) Delete(m *M) error {
	t, ctx := s.t, s.context()
	return t.Query().WithContext(ctx).DeleteModel(m)
}

// Create inserts m. Auto-increment keys are read back, UUID keys generated.
func (q Query[M, K]) Create(m *M) error {
	ctx := q.context()
	if q.table.state(m).exists {
		return errors.New(errCreateExisting)
	}
	return q.WithContext(ctx).Save(m)
}

// Save inserts m if it is new, otherwise updates its dirty columns.
func (q Query[M, K]) Save(m *M) error {
	ctx := q.context()
	t := q.table
	if err := t.fire(ctx, Saving, m); err != nil {
		return err
	}
	var err error
	if t.state(m).exists {
		err = q.performUpdate(ctx, m)
	} else {
		err = q.performInsert(ctx, m)
	}
	if err != nil {
		return err
	}
	return t.fire(ctx, Saved, m)
}

// assignKey fills a missing uuid or ulid primary key (HasUuids / HasUlids).
func (t *Table[M, K]) assignKey(m *M) {
	switch {
	case t.KeyType == KeyUUID && isZero(t.key(m)):
		t.setValue(m, t.PrimaryKey, NewUUIDv7())
	case t.KeyType == KeyULID && isZero(t.key(m)):
		t.setValue(m, t.PrimaryKey, NewULID())
	}
}

func (q Query[M, K]) performInsert(ctx context.Context, m *M) error {
	t := q.table
	if err := t.fire(ctx, Creating, m); err != nil {
		return err
	}
	if timestamps(ctx) {
		ts := t.now()
		for _, c := range []string{t.CreatedAt, t.UpdatedAt} {
			if c != noColumn && isZero(t.value(m, c)) {
				t.setValue(m, c, ts)
			}
		}
	}
	t.assignKey(m)
	autoKey := t.KeyType == KeyAutoIncrement && t.PrimaryKey != noKey && isZero(t.key(m))
	cols := slices.DeleteFunc(slices.Clone(t.Columns), func(c string) bool { return autoKey && c == t.PrimaryKey })

	if done, err := q.insertDoc(ctx, m); done {
		return err
	}
	c, err := q.conn(ctx)
	if err != nil {
		return err
	}
	if autoKey {
		if err := needAutoKeys(c.Dialect, t.Name); err != nil {
			return err
		}
	}
	stmt := func(b *SQL) {
		q.renderInsert(b, insertVerb, cols, []*M{m})
		if autoKey && c.Dialect.Returning() {
			b.Write(keywordReturning)
			b.Ident(t.PrimaryKey)
		}
	}
	switch {
	case autoKey && c.Dialect.Returning():
		rows, err := q.queryWrite(ctx, stmt)
		if err != nil {
			return err
		}
		if err := scanReturnedKey(rows, t.ptr(m, t.PrimaryKey)); err != nil {
			return fmt.Errorf(errFmtInsertInto, t.Name, err)
		}
	default:
		res, err := q.exec(ctx, stmt)
		if err != nil {
			return err
		}
		if autoKey {
			id, err := res.LastInsertId()
			if err != nil {
				return err
			}
			t.setValue(m, t.PrimaryKey, id)
		}
	}
	st := t.state(m)
	t.sync(m)
	st.recentlyCreated = true
	st.changes = slices.Clone(t.Columns)
	return t.fire(ctx, Created, m)
}

func scanReturnedKey(rows *resultRows, dst any) error {
	defer closeRows(rows)
	if !rows.Next() {
		return cmp.Or(rows.Err(), errors.New(errNoReturnedKey))
	}
	if err := rows.Scan(dst); err != nil {
		return err
	}
	return rows.Err()
}

func (q Query[M, K]) insertDoc(ctx context.Context, m *M) (bool, error) {
	if _, ok, err := q.docstore(ctx); err != nil {
		return true, err
	} else if !ok {
		return false, nil
	}
	t := q.table
	if err := q.writeDocs(ctx, methodInsert, []*M{m}); err != nil {
		return true, err
	}
	st := t.state(m)
	t.sync(m)
	st.recentlyCreated = true
	st.changes = slices.Clone(t.Columns)
	return true, t.fire(ctx, Created, m)
}

func (q Query[M, K]) performUpdate(ctx context.Context, m *M) error {
	t := q.table
	st := t.state(m)
	if len(t.Dirty(m)) == emptyLen {
		st.changes = nil
		return nil
	}
	if err := t.fire(ctx, Updating, m); err != nil {
		return err
	}
	if t.UpdatedAt != noColumn && timestamps(ctx) && !slices.Contains(t.Dirty(m), t.UpdatedAt) {
		t.setValue(m, t.UpdatedAt, t.now())
	}
	dirty := t.Dirty(m)
	sets := make([]Assignment[M], len(dirty))
	for i, c := range dirty {
		sets[i] = setLiteral[M](c, t.dbValue(m, c))
	}
	if _, err := q.instance(m).update(ctx, sets); err != nil {
		return err
	}
	t.sync(m)
	st.recentlyCreated = false
	st.changes = dirty
	return t.fire(ctx, Updated, m)
}

// instance is a query for exactly m's row, by its original key, ignoring
// global scopes (newModelQuery()).
func (q Query[M, K]) instance(m *M) Query[M, K] {
	t := q.table
	keyed := m
	if orig, ok := t.original(m); ok {
		keyed = orig
	}
	key, err := t.keyOf(t.key(keyed))
	if err != nil {
		q.err = cmp.Or(q.err, err)
		return q
	}
	return t.Query().On(q.onConn).WithoutGlobalScopes().WhereKey(key)
}

// DeleteModel deletes m — soft deletes it if the table uses soft deletes.
func (q Query[M, K]) DeleteModel(m *M) error {
	ctx := q.context()
	t := q.table
	if t.PrimaryKey == noKey {
		return errors.New(errDeleteWithoutKey)
	}
	if err := t.fire(ctx, Deleting, m); err != nil {
		return err
	}
	if t.softDeletes() {
		ts := t.now()
		t.setValue(m, t.DeletedAt, ts)
		sets := []Assignment[M]{setLiteral[M](t.DeletedAt, ts)}
		if t.UpdatedAt != noColumn && timestamps(ctx) {
			t.setValue(m, t.UpdatedAt, ts)
			sets = append(sets, setLiteral[M](t.UpdatedAt, ts))
		}
		if _, err := q.instance(m).update(ctx, sets); err != nil {
			return err
		}
		t.sync(m)
		if err := t.fire(ctx, Trashed, m); err != nil {
			return err
		}
	} else {
		if _, err := q.instance(m).hardDelete(ctx); err != nil {
			return err
		}
		t.state(m).exists = false
	}
	return t.fire(ctx, Deleted, m)
}

// ForceDelete permanently deletes m, even with soft deletes.
func (q Query[M, K]) ForceDeleteModel(m *M) error {
	ctx := q.context()
	t := q.table
	if err := t.fire(ctx, ForceDeleting, m); err != nil {
		return err
	}
	if err := t.fire(ctx, Deleting, m); err != nil {
		return err
	}
	if _, err := q.instance(m).hardDelete(ctx); err != nil {
		return err
	}
	t.state(m).exists = false
	if err := t.fire(ctx, Deleted, m); err != nil {
		return err
	}
	return t.fire(ctx, ForceDeleted, m)
}

func (s Session[M, K]) ForceDelete(m *M) error {
	t, ctx := s.t, s.context()
	return t.Query().WithContext(ctx).ForceDeleteModel(m)
}

// Restore un-deletes a soft deleted model.
func (s Session[M, K]) Restore(m *M) error {
	t, ctx := s.t, s.context()
	if err := t.fire(ctx, Restoring, m); err != nil {
		return err
	}
	t.field(m, t.DeletedAt).SetZero()
	if err := t.Query().WithContext(ctx).Save(m); err != nil {
		return err
	}
	return t.fire(ctx, Restored, m)
}

// Trashed reports whether m is soft deleted.
func (t *Table[M, K]) Trashed(m *M) bool { return t.softDeletes() && !isZero(t.value(m, t.DeletedAt)) }

// Touch updates m's updated-at timestamp.
func (s Session[M, K]) Touch(m *M) error {
	t, ctx := s.t, s.context()
	if t.UpdatedAt == noColumn {
		return nil
	}
	t.setValue(m, t.UpdatedAt, t.now())
	return t.WithContext(ctx).Save(m)
}

// Refresh reloads m's columns from the database.
func (s Session[M, K]) Refresh(m *M) error {
	t, ctx := s.t, s.context()
	fresh, err := t.WithContext(ctx).Fresh(m)
	if err != nil {
		return err
	}
	for i := range t.Columns {
		t.fieldAt(m, i).Set(t.fieldAt(&fresh, i))
	}
	t.sync(m)
	return nil
}

// Fresh returns a newly loaded copy of m.
func (s Session[M, K]) Fresh(m *M) (M, error) {
	t, ctx := s.t, s.context()
	key, err := t.keyOf(t.key(m))
	if err != nil {
		var zero M
		return zero, err
	}
	return t.Query().WithoutGlobalScopes().WithContext(ctx).Find(key)
}

// Replicate returns an unsaved copy of m without its key, timestamps and
// the except columns.
func (s Session[M, K]) Replicate(m *M, except ...AnyColumn[M]) (M, error) {
	t, ctx := s.t, s.context()
	c := *m
	*t.state(&c) = Model{}
	for _, name := range []string{t.PrimaryKey, t.CreatedAt, t.UpdatedAt, t.DeletedAt} {
		if name != noColumn {
			t.field(&c, name).SetZero()
		}
	}
	for _, col := range except {
		reflect.ValueOf(col.anyPtr(&c)).Elem().SetZero()
	}
	return c, t.fire(ctx, Replicating, &c)
}

// Destroy deletes the models with the given keys, firing events for each.
func (s Session[M, K]) Destroy(ids ...K) (int, error) {
	t, ctx := s.t, s.context()
	models, err := t.Query().WithContext(ctx).FindMany(ids...)
	if err != nil {
		return noCount, err
	}
	for i := range models {
		if err := t.WithContext(ctx).Delete(&models[i]); err != nil {
			return i, err
		}
	}
	return len(models), nil
}

// ---------------------------------------------------------------------------
// Find-or-create family
// ---------------------------------------------------------------------------

// FirstOrNew finds a model matching attrs, or returns a new unsaved one
// filled with attrs and values.
//
//	Users.Query().WithContext(ctx).FirstOrNew(orm.Attrs(Users.Email.Set("a@b.c")), Users.Name.Set("A"))
func (q Query[M, K]) FirstOrNew(attrs []Assignment[M], values ...Assignment[M]) (M, error) {
	ctx := q.context()
	m, err := q.Where(matching(attrs)...).WithContext(ctx).First()
	if errors.Is(err, ErrNotFound) {
		var fresh M
		fill(&fresh, attrs, values)
		return fresh, nil
	}
	return m, err
}

// FirstOrCreate finds a model matching attrs or creates it with attrs and values.
func (q Query[M, K]) FirstOrCreate(attrs []Assignment[M], values ...Assignment[M]) (M, error) {
	ctx := q.context()
	m, err := q.WithContext(ctx).FirstOrNew(attrs, values...)
	if err != nil || q.table.state(&m).exists {
		return m, err
	}
	return m, q.WithContext(ctx).Create(&m)
}

// UpdateOrCreate updates the model matching attrs with values, or creates it.
func (q Query[M, K]) UpdateOrCreate(attrs []Assignment[M], values ...Assignment[M]) (M, error) {
	ctx := q.context()
	m, err := q.WithContext(ctx).FirstOrNew(attrs, values...)
	if err != nil {
		return m, err
	}
	fill(&m, nil, values)
	return m, q.WithContext(ctx).Save(&m)
}

// CreateOrFirst inserts a model with attrs and values, or — when that
// violates a unique constraint — returns the existing row matching attrs.
// Inside a transaction the insert runs in a nested one, so its failure
// doesn't poison the outer Postgres transaction. Where a failed insert
// cannot be contained — no unique constraints (ClickHouse), or a
// transaction without savepoints that the failure would abort (DuckDB,
// MongoDB) — it looks the row up first instead (FirstOrCreate).
func (q Query[M, K]) CreateOrFirst(attrs []Assignment[M], values ...Assignment[M]) (M, error) {
	ctx := q.context()
	c, err := lookup(ctx, q.connName())
	if err != nil {
		var zero M
		return zero, err
	}
	if _, emulated := c.Dialect.(conflictEmulator); emulated || flatTransaction(ctx, q.connName()) {
		return q.WithContext(ctx).FirstOrCreate(attrs, values...)
	}
	var m M
	fill(&m, attrs, values)
	create := func(ctx context.Context) error { return q.WithContext(ctx).Create(&m) }
	if InTransactionOn(ctx, q.connName()) {
		err = TransactionOn(ctx, q.connName(), create)
	} else {
		err = create(ctx)
	}
	if IsUniqueViolation(err) {
		return q.Where(matching(attrs)...).WithContext(ctx).First()
	}
	return m, err
}

// Attrs groups assignments used as match attributes.
func Attrs[M any](as ...Assignment[M]) []Assignment[M] { return as }

func matching[M any](attrs []Assignment[M]) []Cond[M] {
	conds := make([]Cond[M], len(attrs))
	for i, a := range attrs {
		conds[i] = a.match
	}
	return conds
}

func fill[M any](m *M, sets ...[]Assignment[M]) {
	for _, s := range sets {
		for _, a := range s {
			if a.apply != nil {
				a.apply(m)
			}
		}
	}
}

// Fill applies assignments to a model in memory (fill()).
func Fill[M any](m *M, sets ...Assignment[M]) { fill(m, sets) }

// ---------------------------------------------------------------------------
// Mass writes (no model events, like Eloquent's query-level methods)
// ---------------------------------------------------------------------------

// Update updates every matching row, maintaining updated-at.
func (q Query[M, K]) Update(sets ...Assignment[M]) (int64, error) {
	ctx := q.context()
	t := q.table
	if t.UpdatedAt != noColumn && timestamps(ctx) && !slices.ContainsFunc(sets, func(a Assignment[M]) bool { return a.col == t.UpdatedAt }) {
		sets = append(slices.Clip(sets), setLiteral[M](t.UpdatedAt, t.now()))
	}
	return q.update(ctx, sets)
}

func (q Query[M, K]) update(ctx context.Context, sets []Assignment[M]) (int64, error) {
	if len(sets) == emptyLen {
		return noCount, fmt.Errorf(errFmtNoColumnsToSet, q.table.Name)
	}
	q = q.prepared()
	cs := colSets(sets)
	if n, ok, err := q.updateDocs(ctx, cs); ok {
		return n, err
	}
	where, err := q.mutationWhere()
	if err != nil {
		return noCount, err
	}
	return mutate(ctx, q.connName(), q.table.Name, where, func(b *SQL) { writeUpdate(b, q.table.Name, cs, where) })
}

// Increment adds by to a numeric column on every matching row.
func (q Query[M, K]) Increment[V Number](col Column[M, K, V], by V, extra ...Assignment[M]) (int64, error) {
	ctx := q.context()
	return q.WithContext(ctx).Update(append([]Assignment[M]{{colSet: increment(col, col.name, by)}}, extra...)...)
}

func (q Query[M, K]) Decrement[V Number](col Column[M, K, V], by V, extra ...Assignment[M]) (int64, error) {
	ctx := q.context()
	return q.WithContext(ctx).Update(append([]Assignment[M]{{colSet: decrement(col, col.name, by)}}, extra...)...)
}

// Delete deletes every matching row — soft deletes if the table uses them.
func (q Query[M, K]) Delete() (int64, error) {
	ctx := q.context()
	if q.table.softDeletes() {
		return q.WithContext(ctx).Update(setLiteral[M](q.table.DeletedAt, q.table.now()))
	}
	return q.hardDelete(ctx)
}

// ForceDelete permanently deletes every matching row.
func (q Query[M, K]) ForceDelete() (int64, error) {
	ctx := q.context()
	return q.hardDelete(ctx)
}

// Restore un-deletes every matching soft deleted row.
func (q Query[M, K]) Restore() (int64, error) {
	ctx := q.context()
	return q.OnlyTrashed().WithContext(ctx).Update(setLiteral[M](q.table.DeletedAt, nil))
}

// increment adds by to the column e renders as; decrement subtracts it.
// Both carry the signed amount for document stores.
func increment[V Number](e AnyExpr, col string, by V) colSet {
	return colSet{col: col, expr: arith(e, plusOp, by), inc: by}
}

func decrement[V Number](e AnyExpr, col string, by V) colSet {
	return colSet{col: col, expr: arith(e, minusOp, by), inc: negated(by)}
}

func arith(e AnyExpr, op string, by any) frag {
	return func(b *SQL) { e.build(b); b.Write(op); b.Arg(by) }
}

// negated is -v, widened to int64 for unsigned types, which cannot hold it.
func negated[V Number](v V) any {
	switch reflect.ValueOf(v).Kind() {
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return -int64(v)
	}
	return -v
}

// writeUpdate renders an UPDATE of table in the dialect's mutation form,
// with where writing the WHERE clause.
func writeUpdate(b *SQL, table string, sets []colSet, where frag) {
	b.Dialect.UpdatePrefix(b, table)
	b.Write(sqltext.Space)
	for i, s := range sets {
		if i > firstIndex {
			b.Write(sqltext.ListSeparator)
		}
		b.Ident(s.col)
		b.Write(sqltext.Equals)
		s.renderValue(b)
	}
	mutationWhere(b, where)
	mutationSuffix(b)
}

// writeDelete renders a DELETE from table in the dialect's mutation form.
func writeDelete(b *SQL, table string, where frag) {
	b.Dialect.DeletePrefix(b, table)
	mutationWhere(b, where)
	mutationSuffix(b)
}

// mutationWhere writes where, or WHERE 1 when it is empty on a dialect
// whose mutations require a condition (ClickHouse).
func mutationWhere(b *SQL, where frag) {
	n := b.sb.Len()
	where(b)
	if _, ok := b.Dialect.(interface{ mutationNeedsWhere() }); ok && b.sb.Len() == n {
		b.Write(sqltext.Where, intTrue)
	}
}

func mutationSuffix(b *SQL) {
	if m, ok := b.Dialect.(interface{ mutationSuffix(*SQL) }); ok {
		m.mutationSuffix(b)
	}
}

func (q Query[M, K]) hardDelete(ctx context.Context) (int64, error) {
	q = q.prepared()
	if n, ok, err := q.deleteDocs(ctx); ok {
		return n, err
	}
	where, err := q.mutationWhere()
	if err != nil {
		return noCount, err
	}
	return mutate(ctx, q.connName(), q.table.Name, where, func(b *SQL) { writeDelete(b, q.table.Name, where) })
}

// mutationWhere narrows a limited or offset mutation to the keys its
// SELECT picks, in its order: no engine limits UPDATE and DELETE alike.
func (q Query[M, K]) mutationWhere() (frag, error) {
	if q.limit == noLimit && q.offset == noOffset {
		return q.renderWhere, nil
	}
	if q.table.PrimaryKey == noKey {
		return nil, fmt.Errorf(errFmtLimitedMutationKey, q.table.Name)
	}
	q.extras, q.eager = nil, nil
	key := q.table.column(q.table.PrimaryKey)
	return keyedWhere(q.table.PrimaryKey, func(b *SQL) { q.renderSelect(b, key.f) }), nil
}

// keyedWhere is WHERE key IN the keys sel selects, through a derived
// table so MySQL accepts the mutated table in its own subquery.
func keyedWhere(key string, sel frag) frag {
	return func(b *SQL) {
		b.Write(sqltext.Where)
		b.Ident(key)
		b.Write(sqltext.In, selectKeyword)
		b.Ident(key)
		b.Write(sqltext.From, sqltext.OpenParen)
		sel(b)
		b.Write(sqltext.CloseParen, sqltext.As)
		b.Ident(mutatedKeysAlias)
		b.Write(sqltext.CloseParen)
	}
}

func (q Query[M, K]) renderWhere(b *SQL) {
	if q.err != nil {
		b.fail(q.err)
	}
	if len(q.where) > emptyLen {
		b.Write(sqltext.Where)
		And(q.where...).f(b)
	}
}

// InsertUsing inserts the rows selected by sub (insertUsing).
func (q Query[M, K]) InsertUsing[O any, OK comparable](cols []AnyColumn[M], sub Query[O, OK], selects ...AnyExpr) (int64, error) {
	ctx := q.context()
	return insertUsing(ctx, q.connName(), q.table.Name, names(cols), func(b *SQL) {
		sub.renderSelect(b, func(b *SQL) {
			for i, e := range selects {
				if i > firstIndex {
					b.Write(sqltext.ListSeparator)
				}
				e.build(b)
			}
		})
	})
}

// insertUsing inserts the rows the SELECT sub renders into cols of table.
func insertUsing(ctx context.Context, conn, table string, cols []string, sub frag) (int64, error) {
	res, err := execOn(ctx, conn, func(b *SQL) {
		b.Write(sqltext.InsertInto)
		b.Ident(table)
		b.Write(columnListOpen)
		for i, c := range cols {
			if i > firstIndex {
				b.Write(sqltext.ListSeparator)
			}
			b.Ident(c)
		}
		b.Write(columnListClose)
		sub(b)
	})
	if err != nil {
		return noCount, err
	}
	return res.RowsAffected()
}

// Truncate empties the table and resets its auto-increment counter.
func (s Session[M, K]) Truncate() error {
	t, ctx := s.t, s.context()
	return t.Query().WithContext(ctx).Truncate()
}

// Truncate empties the table on the query's connection, resetting its
// auto-increment counter; on a document store it deletes every document.
// The query's conditions do not apply.
func (q Query[M, K]) Truncate() error {
	ctx := q.context()
	t := q.table
	if ds, ok, err := q.docstore(ctx); err != nil {
		return err
	} else if ok {
		if err := writable(ctx); err != nil {
			return err
		}
		start := time.Now()
		_, err := ds.DeleteDocs(ctx, Plan{Table: t.Name, Key: t.PrimaryKey})
		emitDocRaw(q.connName(), docVerbTruncate+t.Name, time.Since(start), err)
		return err
	}
	c, err := q.conn(ctx)
	if err != nil {
		return err
	}
	for _, stmt := range c.Dialect.Truncate(t.Name) {
		if _, err := q.exec(ctx, func(b *SQL) { b.Write(stmt) }); err != nil &&
			!strings.Contains(err.Error(), sqliteNoSequenceTable) {
			return err
		}
	}
	return nil
}

// Prune deletes every matching model one by one, firing events — force
// deleting soft deletable models (Prunable). For a mass delete without
// events (MassPrunable) use Delete or ForceDelete.
func (q Query[M, K]) Prune(chunk int) (int, error) {
	ctx := q.context()
	t, n := q.table, noCount
	for models, err := range q.WithTrashed().chunksByID(ctx, chunk) {
		if err != nil {
			return n, err
		}
		for i := range models {
			bound := q.WithContext(ctx)
			del := bound.DeleteModel
			if t.softDeletes() {
				del = bound.ForceDeleteModel
			}
			if err := del(&models[i]); err != nil {
				return n, err
			}
			n++
		}
	}
	return n, nil
}

// SaveQuietly, DeleteQuietly, ForceDeleteQuietly and RestoreQuietly skip model events.
func (s Session[M, K]) SaveQuietly(m *M) error {
	return s.with(WithoutEvents(s.context())).Save(m)
}

func (s Session[M, K]) DeleteQuietly(m *M) error {
	return s.with(WithoutEvents(s.context())).Delete(m)
}

func (s Session[M, K]) ForceDeleteQuietly(m *M) error {
	return s.with(WithoutEvents(s.context())).ForceDelete(m)
}

func (s Session[M, K]) RestoreQuietly(m *M) error {
	return s.with(WithoutEvents(s.context())).Restore(m)
}

type noTimestampsKey struct{}

// WithoutTimestamps returns a ctx in which created/updated timestamps are
// not maintained (Model::withoutTimestamps).
func WithoutTimestamps(ctx context.Context) context.Context {
	return context.WithValue(ctx, noTimestampsKey{}, true)
}

func timestamps(ctx context.Context) bool { return ctx.Value(noTimestampsKey{}) == nil }

// Insert bulk-inserts rows as-is: no events, no timestamps (insert()).
func (q Query[M, K]) Insert(ms ...M) error {
	ctx := q.context()
	return q.insertRows(ctx, ms, conflict{})
}

// InsertOrIgnore bulk-inserts, skipping rows that violate unique constraints.
func (q Query[M, K]) InsertOrIgnore(ms ...M) error {
	ctx := q.context()
	return q.insertRows(ctx, ms, conflict{kind: conflictIgnore})
}

// InsertGetID inserts one row as-is and returns the database-generated
// key (insertGetId); the table needs an auto-increment primary key.
func (q Query[M, K]) InsertGetID(m M) (int64, error) {
	ctx := q.context()
	t := q.table
	if t.PrimaryKey == noKey || t.KeyType != KeyAutoIncrement {
		return noID, fmt.Errorf(errFmtNoAutoIncrementKey, t.Name)
	}
	if !isZero(t.key(&m)) {
		return noID, fmt.Errorf(errFmtKeyAlreadySet, t.Name)
	}
	cols := slices.DeleteFunc(slices.Clone(t.Columns), func(c string) bool { return c == t.PrimaryKey })
	return insertGetID(ctx, q.connName(), t.Name, t.PrimaryKey, func(b *SQL) { q.renderInsert(b, insertVerb, cols, []*M{&m}) })
}

// Upsert inserts rows or updates the update columns (default: all others)
// when uniqueBy conflicts. Timestamps are maintained.
func (q Query[M, K]) Upsert(ms []M, uniqueBy []AnyColumn[M], update ...AnyColumn[M]) error {
	ctx := q.context()
	t := q.table
	ts := t.now()
	for i := range ms {
		for _, c := range []string{t.CreatedAt, t.UpdatedAt} {
			if c != noColumn && isZero(t.value(&ms[i], c)) {
				t.setValue(&ms[i], c, ts)
			}
		}
	}
	uniq := names(uniqueBy)
	upd := names(update)
	if len(upd) == emptyLen {
		for _, c := range t.Columns {
			if !slices.Contains(uniq, c) && c != t.PrimaryKey && c != t.CreatedAt {
				upd = append(upd, c)
			}
		}
	} else if t.UpdatedAt != noColumn && !slices.Contains(upd, t.UpdatedAt) {
		upd = append(upd, t.UpdatedAt)
	}
	return q.insertRows(ctx, ms, conflict{kind: conflictUpdate, uniqueBy: uniq, update: upd})
}

func (q Query[M, K]) insertRows(ctx context.Context, ms []M, c conflict) error {
	if len(ms) == emptyLen {
		return nil
	}
	t := q.table
	ptrs := make([]*M, len(ms))
	for i := range ms {
		ptrs[i] = &ms[i]
	}
	if ds, ok, err := q.docstore(ctx); err != nil {
		return err
	} else if ok {
		for _, m := range ptrs {
			t.assignKey(m) // document stores have no generated keys
		}
		docs, err := q.docMaps(methodInsert, ptrs)
		if err != nil {
			return err
		}
		return c.storeDocs(ctx, ds, q.connName(), t.Name, docs, t.PrimaryKey)
	}
	if t.KeyType != KeyAutoIncrement || t.PrimaryKey == noKey {
		return q.insertSQLRows(ctx, t.Columns, ptrs, c)
	}
	keyed := slices.DeleteFunc(slices.Clone(ptrs), func(m *M) bool { return isZero(t.key(m)) })
	unkeyed := slices.DeleteFunc(ptrs, func(m *M) bool { return !isZero(t.key(m)) })
	generated := slices.DeleteFunc(slices.Clone(t.Columns), func(c string) bool { return c == t.PrimaryKey })
	switch {
	case len(keyed) == emptyLen:
		return q.insertSQLRows(ctx, generated, unkeyed, c)
	case len(unkeyed) == emptyLen:
		return q.insertSQLRows(ctx, t.Columns, keyed, c)
	}
	return TransactionOn(ctx, q.connName(), func(ctx context.Context) error {
		if err := q.insertSQLRows(ctx, generated, unkeyed, c); err != nil {
			return err
		}
		return q.insertSQLRows(ctx, t.Columns, keyed, c)
	})
}

// insertSQLRows inserts ms over cols in one statement.
func (q Query[M, K]) insertSQLRows(ctx context.Context, cols []string, ms []*M, c conflict) error {
	return insertSQL(ctx, q.connName(), q.table.Name, cols, q.modelRows(cols, ms), c, q.table.PrimaryKey)
}

func (q Query[M, K]) renderInsert(b *SQL, verb string, cols []string, ms []*M) {
	writeInsert(b, verb, q.table.Name, cols, q.modelRows(cols, ms))
}

// modelRows is ms as insert rows over cols.
func (q Query[M, K]) modelRows(cols []string, ms []*M) [][]colSet {
	rows := make([][]colSet, len(ms))
	for i, m := range ms {
		row := make([]colSet, len(cols))
		for j, c := range cols {
			row[j] = colSet{col: c, raw: q.table.dbValue(m, c)}
		}
		rows[i] = row
	}
	return rows
}

func names[M any](cols []AnyColumn[M]) []string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = c.Name()
	}
	return out
}

func isZero(v any) bool { return v == nil || reflect.ValueOf(v).IsZero() }

// NewULID returns a ULID string (HasUlids): 48-bit millisecond time and
// 80 random bits in Crockford base32.
func NewULID() string {
	const enc = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
	u := timeOrderedID()
	hi, lo := binary.BigEndian.Uint64(u[:uint64Size]), binary.BigEndian.Uint64(u[uint64Size:])
	out := make([]byte, ulidTextSize)
	for i := range slices.Backward(out) {
		out[i] = enc[lo%uint64(len(enc))]
		lo = lo>>base32Bits | hi<<(uint64Bits-base32Bits)
		hi >>= base32Bits
	}
	return string(out)
}

// NewUUIDv7 returns a time-ordered UUID string (HasUuids).
func NewUUIDv7() string {
	u := timeOrderedID()
	u[uuidVersionStart] = u[uuidVersionStart]&uuidVersionMask | uuidVersion7
	u[uuidVariantStart] = u[uuidVariantStart]&uuidVariantMask | uuidVariantRFC9562
	return formatUUID(u[:])
}

func timeOrderedID() [binaryIDSize]byte {
	var u [binaryIDSize]byte
	binary.BigEndian.PutUint64(u[:uint64Size], uint64(time.Now().UnixMilli())<<unixMillisShift)
	rand.Read(u[unixMillisSize:])
	return u
}
