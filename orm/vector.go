package orm

import (
	"bytes"
	"database/sql/driver"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// VectorMetric is the distance metric for nearest-neighbour ordering.
type VectorMetric int

const (
	// L2 is squared Euclidean distance (pgvector <->, array_distance).
	L2 VectorMetric = iota
	// Cosine is 1 - cosine similarity (pgvector <=>).
	Cosine
	// InnerProduct is the negative dot product ordering of pgvector (<#>);
	// plain similarity on other engines.
	InnerProduct
)

const (
	vectorOpen          = '['
	vectorClose         = ']'
	vectorSeparator     = ","
	vectorBrackets      = string(vectorOpen) + string(vectorClose)
	shortestPrecision   = -1
	componentBits       = 64
	packedComponentSize = 4
	anyInfinity         = 0
	noRemainder         = 0
	blankVector         = ""
	invalidFloat        = 0
)

const (
	errFmtVectorSize      = "orm: a %d-dimension vector cannot hold %d components"
	errFmtVectorNotFinite = "orm: vector component %d is %v; components must be finite"
	errFmtScanComponent   = "orm: scanning vector component %d: %w"
	errFmtScanVector      = "orm: cannot scan %T into a Vector"
	errFmtPackedVector    = "orm: %d bytes are not a packed float32 vector"
	errFmtNotANumber      = "not a number: %T"
	errFmtNotOneList      = "orm: scanning vector %q: not one bracketed list of numbers"
	errFmtParseVector     = "orm: scanning vector %q: %w"
)

// Vector is a fixed-size float vector column — pgvector's vector type,
// DuckDB's FLOAT[N], Qdrant's named vectors. Each dimension is its own Go
// type via the D- markers (Go cannot take a number as a type argument), so
// Docs.Embedding (Vector[D3]) and Docs.Fingerprint (Vector[D128]) cannot be
// mixed, and a Vector column cannot be compared to a string.
//
//	type Doc struct {
//		orm.Model
//		ID        int64            `db:"id"`
//		Embedding orm.Vector[orm.D3] `db:"embedding"`
//	}
//
// Ordering with Nearest runs a nearest-neighbour search on the engine —
// an index-backed one with pgvector's HNSW or a Qdrant collection.
type Vector[N Dimension] struct{ comps []float64 }

// Dimension is a vector size marker: orm.Vector[orm.D3] is a
// 3-dimensional vector, and every vector built, scanned or decoded is
// checked against it.
type Dimension interface {
	~int
	Dim() int
}

// Dimension markers for Vector's type argument.
type (
	D2    int
	D3    int
	D4    int
	D5    int
	D6    int
	D7    int
	D8    int
	D9    int
	D10   int
	D12   int
	D16   int
	D24   int
	D32   int
	D48   int
	D64   int
	D96   int
	D128  int
	D160  int
	D256  int
	D384  int
	D512  int
	D640  int
	D768  int
	D896  int
	D1024 int
	D1280 int
	D1536 int
	D2048 int
	D3072 int
	D4096 int
)

const (
	d2Dim    = 2
	d3Dim    = 3
	d4Dim    = 4
	d5Dim    = 5
	d6Dim    = 6
	d7Dim    = 7
	d8Dim    = 8
	d9Dim    = 9
	d10Dim   = 10
	d12Dim   = 12
	d16Dim   = 16
	d24Dim   = 24
	d32Dim   = 32
	d48Dim   = 48
	d64Dim   = 64
	d96Dim   = 96
	d128Dim  = 128
	d160Dim  = 160
	d256Dim  = 256
	d384Dim  = 384
	d512Dim  = 512
	d640Dim  = 640
	d768Dim  = 768
	d896Dim  = 896
	d1024Dim = 1024
	d1280Dim = 1280
	d1536Dim = 1536
	d2048Dim = 2048
	d3072Dim = 3072
	d4096Dim = 4096
)

func (D2) Dim() int    { return d2Dim }
func (D3) Dim() int    { return d3Dim }
func (D4) Dim() int    { return d4Dim }
func (D5) Dim() int    { return d5Dim }
func (D6) Dim() int    { return d6Dim }
func (D7) Dim() int    { return d7Dim }
func (D8) Dim() int    { return d8Dim }
func (D9) Dim() int    { return d9Dim }
func (D10) Dim() int   { return d10Dim }
func (D12) Dim() int   { return d12Dim }
func (D16) Dim() int   { return d16Dim }
func (D24) Dim() int   { return d24Dim }
func (D32) Dim() int   { return d32Dim }
func (D48) Dim() int   { return d48Dim }
func (D64) Dim() int   { return d64Dim }
func (D96) Dim() int   { return d96Dim }
func (D128) Dim() int  { return d128Dim }
func (D160) Dim() int  { return d160Dim }
func (D256) Dim() int  { return d256Dim }
func (D384) Dim() int  { return d384Dim }
func (D512) Dim() int  { return d512Dim }
func (D640) Dim() int  { return d640Dim }
func (D768) Dim() int  { return d768Dim }
func (D896) Dim() int  { return d896Dim }
func (D1024) Dim() int { return d1024Dim }
func (D1280) Dim() int { return d1280Dim }
func (D1536) Dim() int { return d1536Dim }
func (D2048) Dim() int { return d2048Dim }
func (D3072) Dim() int { return d3072Dim }
func (D4096) Dim() int { return d4096Dim }

func dimOf[N Dimension]() int {
	var n N
	return n.Dim()
}

// VectorOf builds a Vector of dimension N from components that come from
// outside the program, failing when their count is not N.
func VectorOf[N Dimension](fs []float64) (Vector[N], error) {
	var v Vector[N]
	return v, v.set(append([]float64(nil), fs...))
}

// NewVector builds a Vector of dimension N from literal components; it
// panics when their count is not N. Use VectorOf for runtime data.
func NewVector[N Dimension](fs ...float64) Vector[N] {
	v, err := VectorOf[N](fs)
	if err != nil {
		panic(err)
	}
	return v
}

func (v *Vector[N]) set(comps []float64) error {
	if want := dimOf[N](); len(comps) != want {
		return fmt.Errorf(errFmtVectorSize, want, len(comps))
	}
	for i, c := range comps {
		if math.IsNaN(c) || math.IsInf(c, anyInfinity) {
			return fmt.Errorf(errFmtVectorNotFinite, i, c)
		}
	}
	v.comps = comps
	return nil
}

// NewVector3 is shorthand for NewVector[orm.D3].
func NewVector3(x, y, z float64) Vector[D3] { return NewVector[D3](x, y, z) }

// Floats returns the components; nil for the zero Vector.
func (v Vector[N]) Floats() []float64 { return v.comps }

func (v Vector[N]) String() string {
	fs := make([]string, len(v.comps))
	for i, f := range v.comps {
		fs[i] = strconv.FormatFloat(f, floatFormat, shortestPrecision, componentBits)
	}
	return string(vectorOpen) + strings.Join(fs, vectorSeparator) + string(vectorClose)
}

// Value stores the vector in the text form pgvector accepts; DuckDB casts
// the same form to FLOAT[N]. The zero Vector is NULL.
func (v Vector[N]) Value() (driver.Value, error) {
	if v.comps == nil {
		return nil, nil
	}
	return v.String(), nil
}

// Scan reads the text form back (pgvector returns it in queries).
func (v *Vector[N]) Scan(src any) error {
	switch s := src.(type) {
	case nil:
		*v = Vector[N]{}
		return nil
	case string:
		return v.parse(s)
	case []byte:
		if bytes.HasPrefix(s, []byte{vectorOpen}) && bytes.HasSuffix(s, []byte{vectorClose}) {
			return v.parse(string(s))
		}
		return v.unpack(s)
	case []float64:
		return v.set(append([]float64(nil), s...))
	case []float32:
		comps := make([]float64, len(s))
		for i, f := range s {
			comps[i] = float64(f)
		}
		return v.set(comps)
	case []any:
		comps := make([]float64, len(s))
		for i, f := range s {
			n, err := toFloat(f)
			if err != nil {
				return fmt.Errorf(errFmtScanComponent, i, err)
			}
			comps[i] = n
		}
		return v.set(comps)
	}
	return fmt.Errorf(errFmtScanVector, src)
}

// unpack reads the packed little-endian float32 form MariaDB and MySQL 9
// return for VECTOR columns.
func (v *Vector[N]) unpack(raw []byte) error {
	if len(raw)%packedComponentSize != noRemainder {
		return fmt.Errorf(errFmtPackedVector, len(raw))
	}
	comps := make([]float64, len(raw)/packedComponentSize)
	for i := range comps {
		comps[i] = float64(math.Float32frombits(binary.LittleEndian.Uint32(raw[i*packedComponentSize:])))
	}
	return v.set(comps)
}

// vectorOf reports v's components when v is a non-zero vector value of
// any dimension.
func vectorOf(v any) ([]float64, bool) {
	if vv, ok := v.(interface{ Floats() []float64 }); ok {
		return vv.Floats(), vv.Floats() != nil
	}
	return nil, false
}

func toFloat(v any) (float64, error) {
	switch n := v.(type) {
	case float64:
		return n, nil
	case float32:
		return float64(n), nil
	case int64:
		return float64(n), nil
	case int:
		return float64(n), nil
	case json.Number:
		return n.Float64()
	case string:
		return strconv.ParseFloat(n, componentBits)
	}
	return invalidFloat, fmt.Errorf(errFmtNotANumber, v)
}

// parse reads the text form: exactly one bracketed, comma-separated list.
func (v *Vector[N]) parse(s string) error {
	t := strings.TrimSpace(s)
	if t == blankVector {
		*v = Vector[N]{}
		return nil
	}
	inner, opened := strings.CutPrefix(t, string(vectorOpen))
	inner, closed := strings.CutSuffix(inner, string(vectorClose))
	if !opened || !closed || strings.ContainsAny(inner, vectorBrackets) {
		return fmt.Errorf(errFmtNotOneList, s)
	}
	fs := strings.Split(inner, vectorSeparator)
	comps := make([]float64, len(fs))
	for i, f := range fs {
		x, err := strconv.ParseFloat(strings.TrimSpace(f), componentBits)
		if err != nil {
			return fmt.Errorf(errFmtParseVector, s, err)
		}
		comps[i] = x
	}
	return v.set(comps)
}

func (v Vector[N]) MarshalJSON() ([]byte, error) {
	if v.comps == nil {
		return []byte(jsonNull), nil
	}
	return json.Marshal(v.comps)
}

func (v *Vector[N]) UnmarshalJSON(b []byte) error {
	var fs []float64
	if err := json.Unmarshal(b, &fs); err != nil {
		return err
	}
	if fs == nil {
		*v = Vector[N]{}
		return nil
	}
	return v.set(fs)
}

// Nearest orders rows by distance of the vector expression e from v under
// the metric (pgvector's nearest-neighbours, DuckDB's array_distance, a
// Qdrant search): orm.Nearest(Docs.Vec, q, orm.Cosine). Only a vector of
// e's own dimension compiles. Combined with Limit it is a KNN query.
func Nearest[M any, N Dimension](e Expr[M, Vector[N]], v Vector[N], metric VectorMetric) Order[M] {
	o := Order[M]{f: func(b *SQL) { b.Dialect.VectorDistance(b, e, v, metric) }}
	if c, ok := e.(interface{ docColumn() string }); ok && c.docColumn() != noDocColumn {
		o.vec = &VectorOrder{Column: c.docColumn(), Floats: v.Floats(), Metric: metric}
	}
	return o
}
