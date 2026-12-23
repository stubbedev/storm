package orm

import (
	"database/sql"
	"encoding/hex"
	"fmt"
	"slices"
)

const (
	binaryIDSize     = 16
	uuidTextSize     = 36
	uuidSeparator    = '-'
	uuidTimeMidStart = 4
	uuidVersionStart = 6
	uuidVariantStart = 8
	uuidNodeStart    = 10
	uuidTypeName     = "UUID"

	errFmtColumnTypes      = "orm: reading the result's column types: %w"
	errFmtNoFieldForColumn = "orm: %s has no field for selected column %q"
)

var uuidGroupEnds = [...]int{uuidTimeMidStart, uuidVersionStart, uuidVariantStart, uuidNodeStart}

// resultRows are a query's rows, scanned so that a UUID column a driver
// hands back as 16 raw bytes (DuckDB) reads as its canonical text.
type resultRows struct {
	*sql.Rows
	uuids []bool
}

func (r *resultRows) Scan(dsts ...any) error {
	if r.uuids == nil {
		types, err := r.ColumnTypes()
		if err != nil {
			return fmt.Errorf(errFmtColumnTypes, err)
		}
		r.uuids = make([]bool, len(types))
		for i, t := range types {
			r.uuids[i] = t.DatabaseTypeName() == uuidTypeName
		}
	}
	if !slices.Contains(r.uuids, true) {
		return r.Rows.Scan(dsts...)
	}
	wrapped := slices.Clone(dsts)
	for i, d := range dsts {
		if i < len(r.uuids) && r.uuids[i] {
			wrapped[i] = uuidText{d}
		}
	}
	return r.Rows.Scan(wrapped...)
}

type uuidText struct{ dst any }

func (u uuidText) Scan(src any) error {
	if b, ok := src.([]byte); ok && len(b) == binaryIDSize {
		src = formatUUID(b)
	}
	return nullable(u).Scan(src)
}

func formatUUID(b []byte) string {
	out := make([]byte, emptyLen, uuidTextSize)
	var start int
	for _, end := range uuidGroupEnds {
		out = append(hex.AppendEncode(out, b[start:end]), uuidSeparator)
		start = end
	}
	return string(hex.AppendEncode(out, b[start:]))
}

type modelDests[M any, K comparable] struct {
	table  *Table[M, K]
	fields []int
	cells  []nullable
}

func newModelDests[M any, K comparable](t *Table[M, K], cols []string) (modelDests[M, K], error) {
	l := t.plan()
	if slices.Equal(cols, t.Columns) {
		return modelDests[M, K]{table: t, fields: l.columns, cells: make([]nullable, len(cols))}, nil
	}
	index := l.index
	fields := make([]int, len(cols))
	for i, c := range cols {
		f, ok := index[c]
		if !ok {
			return modelDests[M, K]{}, fmt.Errorf(errFmtNoFieldForColumn, t.Name, c)
		}
		fields[i] = f
	}
	return modelDests[M, K]{table: t, fields: fields, cells: make([]nullable, len(cols))}, nil
}

func (d modelDests[M, K]) args() []any {
	args := make([]any, len(d.cells))
	for i := range d.cells {
		args[i] = &d.cells[i]
	}
	return args
}

func (d modelDests[M, K]) bind(m *M) {
	for i, f := range d.fields {
		d.cells[i].dst = d.table.Field(m, f)
	}
}
