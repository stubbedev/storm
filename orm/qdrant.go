package orm

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/stubbedev/storm/internal/engine"
)

const (
	qdrantKeySize          = "size"
	qdrantKeyDistance      = "distance"
	qdrantKeyVectors       = "vectors"
	qdrantKeyKeys          = "keys"
	qdrantKeyFilter        = "filter"
	qdrantKeyFieldName     = "field_name"
	qdrantKeyFieldSchema   = "field_schema"
	qdrantKeyVector        = "vector"
	qdrantKeyLimit         = "limit"
	qdrantKeyWithPayload   = "with_payload"
	qdrantKeyWithVector    = "with_vector"
	qdrantKeyOffset        = "offset"
	qdrantKeyOrderBy       = "order_by"
	qdrantKeyPoints        = "points"
	qdrantKeyUpdateVectors = "update_vectors"
	qdrantKeyID            = "id"
	qdrantKeyUpsert        = "upsert"
	qdrantKeyPayload       = "payload"
	qdrantKeyIDs           = "ids"
	qdrantKeySetPayload    = "set_payload"
	qdrantKeyDeletePayload = "delete_payload"
	qdrantKeyOperations    = "operations"
	qdrantKeyExact         = "exact"
	qdrantKeyMust          = "must"
	qdrantKeyHasID         = "has_id"
	qdrantKeyMustNot       = "must_not"
	qdrantKeyIsEmpty       = "is_empty"
	qdrantKeyKey           = "key"
	qdrantKeyRange         = "range"
	qdrantKeyMatch         = "match"
	qdrantKeyAny           = "any"
	qdrantKeyValue         = "value"
	qdrantKeyShould        = "should"
)

const (
	qdrantRangeGt  = "gt"
	qdrantRangeGte = "gte"
	qdrantRangeLt  = "lt"
	qdrantRangeLte = "lte"
)

const (
	qdrantKeywordSchema  = "keyword"
	qdrantTextSchema     = "text"
	qdrantUUIDSchema     = "uuid"
	qdrantIntegerSchema  = "integer"
	qdrantFloatSchema    = "float"
	qdrantBoolSchema     = "bool"
	qdrantDatetimeSchema = "datetime"
)

const (
	qdrantEuclid = "Euclid"
	qdrantCosine = "Cosine"
	qdrantDot    = "Dot"
)

const (
	qdrantPathSeparator     = "/"
	qdrantCollectionsPath   = "/collections"
	qdrantWait              = "?wait=true"
	qdrantPointsPath        = "/points"
	qdrantIndexPath         = "/index"
	qdrantPayloadDeletePath = qdrantPointsPath + "/payload/delete"
	qdrantSearchPath        = qdrantPointsPath + "/search"
	qdrantScrollPath        = qdrantPointsPath + "/scroll"
	qdrantBatchPath         = qdrantPointsPath + "/batch"
	qdrantDeletePath        = qdrantPointsPath + "/delete"
	qdrantCountPath         = qdrantPointsPath + "/count"
	noSuffix                = ""
	contentTypeHeader       = "Content-Type"
	jsonContentType         = "application/json"
	qdrantTimeout           = 30 * time.Second
)

const (
	noStatus      = 0
	noVectorSize  = 0
	singleField   = 1
	singleOrder   = 1
	liftedPart    = 1
	resumePoint   = 1
	minPointID    = 0
	uuidPatternRE = `^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`
)

const (
	onQdrant                  = " on Qdrant"
	reasonRenameCollection    = "renaming a Qdrant collection (Qdrant has no rename; create the new one and copy the points)"
	reasonRenameField         = "renaming a Qdrant payload field (Qdrant cannot move values between keys)"
	reasonCompositePrimaryKey = "a multi-column primary key on Qdrant (the point id is one column)"
	reasonUniqueIndexes       = "unique indexes on Qdrant"
	reasonMultiFieldIndexes   = "multi-field indexes on Qdrant"
	reasonIndexEachField      = " (index each field)"
	reasonPayloadIndexKind    = "a payload index on %s, a field of kind %s; declare it with its type in the same blueprint, e.g. t.Integer(%q).Index()"
	reasonQdrantOrders        = "more than one order (Qdrant orders by payload field or by vector)"
	reasonDescendingOrder     = "descending order (Qdrant order_by is ascending; store a negated field to sort descending)"
	reasonNullsFirst          = "NULLs first (Qdrant sorts points without "
	reasonNullsFirstEnd       = " last)"
	reasonUpsertKey           = "upserting on Qdrant by %v (Qdrant matches only the point id %q)"
	reasonUpdateByVector      = "updating by vector search"
	reasonQdrantIncrements    = "increments on Qdrant, which has no atomic payload arithmetic"
	reasonDeleteByVector      = "deleting by vector search"
	reasonQdrantAggregates    = "aggregates on Qdrant (it has no server-side aggregation)"
	reasonQdrantBinary        = "binary values on Qdrant (payloads are JSON; store them as text)"
	noVectorsDescription      = "no vectors"
	fmtVectorDescription      = "%d-dimension %s vectors"
	fmtPointIDsExist          = "point ids %v exist"
	fmtPointIDRepeats         = "point id %v repeats in one write"
	errFmtQdrantHTTP          = "orm: qdrant %s %s: %d: %s"
	errFmtQdrantVectors       = "orm: qdrant collection %s exists with %s, not %d-dimension %s vectors"
	errFmtQdrantDistance      = "orm: qdrant collection %s uses the unsupported distance %s"
	errFmtQdrantFindNoKey     = "orm: qdrant find on %s: the plan names no key column"
	errFmtQdrantUpsert        = "orm: qdrant upsert into %s: %w"
	errFmtQdrantPointNoKey    = "orm: qdrant insert into %s: every point needs a key in %q"
	errFmtQdrantPointKey      = "orm: qdrant insert into %s: key %s: %w"
	errFmtQdrantPointField    = "orm: qdrant insert into %s: field %s: %w"
	errFmtQdrantPointID       = "%v is not a Qdrant point id (a UUID or an unsigned integer); use key_type=uuid"
	errFmtQdrantUpdate        = "orm: qdrant update on %s: %w"
)

// QdrantStore runs the typed builder against a Qdrant vector database, over
// its REST API — no client library dependency. Collections are named after
// the table; payload fields are the columns; an orm.Vector column becomes
// the collection's (unnamed) vector, and Nearest ordering becomes a search.
//
//	orm.OpenQdrant("qdrant", "http://localhost:6333")
//	s.EnsureCollection(ctx, "docs", 384, orm.Cosine)
//
//	//orm:table docs connection=qdrant key_type=uuid
//	type Doc struct {
//		orm.Model
//		ID    string         `db:"id"`
//		Title string         `db:"title"`
//		Vec   orm.Vector[orm.D384] `db:"vec"`
//	}
//	docs, err := Docs.Query().OrderBy(orm.Nearest(Docs.Vec, q, orm.Cosine)).Limit(10).Get()
type QdrantStore struct {
	base string
	http *http.Client
}

// OpenQdrant connects to a Qdrant REST endpoint and registers the
// connection. A document's key column (the model's primary key, or a row
// query's WithKey) is its point id: a UUID or an unsigned integer.
func OpenQdrant(name, baseURL string) (*QdrantStore, error) {
	s := &QdrantStore{
		base: strings.TrimSuffix(baseURL, qdrantPathSeparator),
		http: &http.Client{Timeout: qdrantTimeout},
	}
	AddDocStore(name, s)
	return s, nil
}

// qdrantHTTPError is a non-2xx REST response, kept typed so callers match
// on the status instead of the message text.
type qdrantHTTPError struct {
	method string
	path   string
	status int
	body   string
}

func (e *qdrantHTTPError) Error() string {
	return fmt.Sprintf(errFmtQdrantHTTP, e.method, e.path, e.status, e.body)
}

// qdrantStatus reports err's HTTP status when err is a Qdrant REST error.
func qdrantStatus(err error) (int, bool) {
	if e, ok := errors.AsType[*qdrantHTTPError](err); ok {
		return e.status, true
	}
	return noStatus, false
}

var qdrantDistances = map[VectorMetric]string{L2: qdrantEuclid, Cosine: qdrantCosine, InnerProduct: qdrantDot}

// EnsureCollection creates the collection if it is missing, with the
// given vector size and distance metric. An existing collection must have
// that size and metric. Migrations declare the same through the schema
// package (a Vector column plus HnswIndex for the metric).
func (s *QdrantStore) EnsureCollection(ctx context.Context, table string, dim int, metric VectorMetric) error {
	want := DocVector{Size: dim, Metric: metric}
	err := s.CreateCollection(ctx, Collection{Name: table, Vector: &want})
	if status, ok := qdrantStatus(err); !ok || status != http.StatusConflict {
		return err
	}
	have, err := s.DescribeCollection(ctx, table)
	if err != nil {
		return err
	}
	if have.Vector == nil || have.Vector.Size != dim || have.Vector.Metric != metric {
		return fmt.Errorf(errFmtQdrantVectors,
			table, describeVector(have.Vector), dim, qdrantDistances[metric])
	}
	return nil
}

func describeVector(v *DocVector) string {
	if v == nil {
		return noVectorsDescription
	}
	return fmt.Sprintf(fmtVectorDescription, v.Size, qdrantDistances[v.Metric])
}

func (s *QdrantStore) Engine() string { return engine.Qdrant }

func (s *QdrantStore) Collections(ctx context.Context) ([]string, error) {
	var res qdrantResult[struct {
		Collections []struct {
			Name string `json:"name"`
		} `json:"collections"`
	}]
	if err := s.do(ctx, http.MethodGet, qdrantCollectionsPath, nil, &res); err != nil {
		return nil, err
	}
	names := make([]string, len(res.Result.Collections))
	for i, c := range res.Result.Collections {
		names[i] = c.Name
	}
	slices.Sort(names)
	return names, nil
}

// CreateCollection creates the collection — with c's vector, or none —
// and a payload index per index. Qdrant payloads are schemaless, so the
// fields themselves need no declaration.
func (s *QdrantStore) CreateCollection(ctx context.Context, c Collection) error {
	vectors := map[string]any{}
	if c.Vector != nil {
		vectors = map[string]any{qdrantKeySize: c.Vector.Size, qdrantKeyDistance: qdrantDistances[c.Vector.Metric]}
	}
	if err := s.do(ctx, http.MethodPut, collectionPath(c.Name, noSuffix), map[string]any{qdrantKeyVectors: vectors}, nil); err != nil {
		return err
	}
	for _, idx := range c.Indexes {
		if err := s.CreateIndex(ctx, c.Name, idx); err != nil {
			return err
		}
	}
	return nil
}

// DescribeCollection reads the vector and the payload indexes; only
// indexed fields are known, since payloads are schemaless.
func (s *QdrantStore) DescribeCollection(ctx context.Context, name string) (Collection, error) {
	var res qdrantResult[struct {
		Config struct {
			Params struct {
				Vectors struct {
					Size     int    `json:"size"`
					Distance string `json:"distance"`
				} `json:"vectors"`
			} `json:"params"`
		} `json:"config"`
		PayloadSchema map[string]struct {
			DataType string `json:"data_type"`
		} `json:"payload_schema"`
	}]
	if err := s.do(ctx, http.MethodGet, collectionPath(name, noSuffix), nil, &res); err != nil {
		return Collection{}, err
	}
	c := Collection{Name: name}
	if v := res.Result.Config.Params.Vectors; v.Size > noVectorSize {
		metric, ok := metricOf(v.Distance)
		if !ok {
			return Collection{}, fmt.Errorf(errFmtQdrantDistance, name, v.Distance)
		}
		c.Vector = &DocVector{Size: v.Size, Metric: metric}
	}
	for _, field := range sortedKeys(res.Result.PayloadSchema) {
		dataType := res.Result.PayloadSchema[field].DataType
		f := DocField{Name: field, Kind: qdrantKinds[dataType], Nullable: true}
		c.Fields = append(c.Fields, f)
		c.Indexes = append(c.Indexes, DocIndex{Name: field, Fields: []DocField{f}, Text: dataType == qdrantTextSchema})
	}
	return c, nil
}

func metricOf(distance string) (metric VectorMetric, found bool) {
	for m, d := range qdrantDistances {
		if d == distance {
			return m, true
		}
	}
	return metric, found
}

// qdrantKinds maps payload index types to field kinds; qdrantSchemas is
// the reverse for the kinds Qdrant can index.
var (
	qdrantKinds = map[string]FieldKind{
		qdrantKeywordSchema: KindString, qdrantTextSchema: KindString, qdrantUUIDSchema: KindString, qdrantIntegerSchema: KindInt,
		qdrantFloatSchema: KindFloat, qdrantBoolSchema: KindBool, qdrantDatetimeSchema: KindTime,
	}
	qdrantSchemas = map[FieldKind]string{
		KindString: qdrantKeywordSchema, KindInt: qdrantIntegerSchema, KindFloat: qdrantFloatSchema, KindBool: qdrantBoolSchema, KindTime: qdrantDatetimeSchema,
	}
)

func (s *QdrantStore) RenameCollection(context.Context, string, string) error {
	return &ErrNotTranslatable{Reason: reasonRenameCollection}
}

// SetFields accepts any fields: Qdrant payloads are schemaless.
func (s *QdrantStore) SetFields(context.Context, string, []DocField) error { return nil }

func (s *QdrantStore) DropFields(ctx context.Context, collection string, fields []string) error {
	return s.do(ctx, http.MethodPost, collectionPath(collection, qdrantPayloadDeletePath+qdrantWait),
		map[string]any{qdrantKeyKeys: fields, qdrantKeyFilter: map[string]any{}}, nil)
}

func (s *QdrantStore) RenameField(context.Context, string, string, string) error {
	return &ErrNotTranslatable{Reason: reasonRenameField}
}

// CreateIndex creates a payload index on the index's single field, typed
// by the field's kind (text for a full text index). Qdrant has no unique
// or multi-field indexes.
func (s *QdrantStore) CreateIndex(ctx context.Context, collection string, idx DocIndex) error {
	switch {
	case idx.Primary && len(idx.Fields) == singleField:
		return nil
	case idx.Primary:
		return &ErrNotTranslatable{Reason: reasonCompositePrimaryKey}
	case idx.Unique:
		return &ErrNotTranslatable{Reason: reasonUniqueIndexes}
	case len(idx.Fields) != singleField:
		return &ErrNotTranslatable{Reason: reasonMultiFieldIndexes + reasonIndexEachField}
	}
	f := idx.Fields[firstIndex]
	schema, ok := qdrantSchemas[f.Kind]
	if idx.Text {
		schema, ok = qdrantTextSchema, f.Kind == KindString
	}
	if !ok {
		return &ErrNotTranslatable{Reason: fmt.Sprintf(reasonPayloadIndexKind, f.Name, f.Kind, f.Name)}
	}
	return s.do(ctx, http.MethodPut, collectionPath(collection, qdrantIndexPath+qdrantWait),
		map[string]any{qdrantKeyFieldName: f.Name, qdrantKeyFieldSchema: schema}, nil)
}

func (s *QdrantStore) DropIndex(ctx context.Context, collection string, idx DocIndex) error {
	if len(idx.Fields) != singleField {
		return &ErrNotTranslatable{Reason: reasonMultiFieldIndexes}
	}
	return s.do(ctx, http.MethodDelete, collectionPath(collection, qdrantIndexPath+qdrantPathSeparator+url.PathEscape(idx.Fields[firstIndex].Name)+qdrantWait), nil, nil)
}

// collectionPath is the REST path of a collection, with suffix appended.
func collectionPath(table, suffix string) string {
	return qdrantCollectionsPath + qdrantPathSeparator + url.PathEscape(table) + suffix
}

// DropCollection removes a collection (dropIfExists in a migration).
func (s *QdrantStore) DropCollection(ctx context.Context, table string) error {
	err := s.do(ctx, http.MethodDelete, collectionPath(table, noSuffix), nil, nil)
	if status, ok := qdrantStatus(err); ok && status == http.StatusNotFound {
		return nil
	}
	return err
}

func (s *QdrantStore) do(ctx context.Context, method, path string, body any, out any) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, s.base+path, rd)
	if err != nil {
		return err
	}
	req.Header.Set(contentTypeHeader, jsonContentType)
	res, err := s.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode >= http.StatusMultipleChoices {
		b, _ := io.ReadAll(res.Body)
		return &qdrantHTTPError{method: method, path: path, status: res.StatusCode, body: string(b)}
	}
	if out == nil {
		return nil
	}
	dec := json.NewDecoder(res.Body)
	dec.UseNumber()
	return dec.Decode(out)
}

// jsonNumbers replaces the json.Numbers a UseNumber decode leaves with
// int64 where the number is an integer that fits and float64 where it
// does not, so integers beyond 2^53 keep every digit.
func jsonNumbers(v any) any {
	switch x := v.(type) {
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return n
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
	case map[string]any:
		for k, e := range x {
			x[k] = jsonNumbers(e)
		}
	case []any:
		for i, e := range x {
			x[i] = jsonNumbers(e)
		}
	}
	return v
}

type qdrantResult[T any] struct {
	Result T `json:"result"`
}

func (s *QdrantStore) FindDocs(ctx context.Context, p Plan) ([]map[string]any, error) {
	table, key := p.Table, p.Key
	if key == noKey {
		return nil, fmt.Errorf(errFmtQdrantFindNoKey, table)
	}
	var after any
	if p.Vector == nil && keyOrdered(p, key) {
		p.Orders = nil
		p.Where, after = liftKeyset(p.Where, key)
	}
	filter, err := qdrantFilter(p.Where)
	if err != nil {
		return nil, err
	}
	if p.Vector != nil {
		return s.search(ctx, p, filter)
	}
	if len(p.Orders) > singleOrder {
		return nil, &ErrNotTranslatable{Reason: reasonQdrantOrders}
	}
	docs, err := s.scroll(ctx, p, filter, after)
	if err != nil {
		return nil, err
	}
	if len(p.Columns) > emptyLen {
		keep := map[string]bool{}
		for _, c := range p.Columns {
			keep[c] = true
		}
		for _, d := range docs {
			for k := range d {
				if !keep[k] {
					delete(d, k)
				}
			}
		}
	}
	return docs, nil
}

type qdrantPoint struct {
	ID      any            `json:"id"`
	Payload map[string]any `json:"payload"`
}

func pointsToDocs(points []qdrantPoint, key string) []map[string]any {
	docs := make([]map[string]any, len(points))
	for i, pt := range points {
		doc := pt.Payload
		if doc == nil {
			doc = map[string]any{}
		}
		jsonNumbers(doc)
		if _, ok := doc[key]; !ok {
			doc[key] = jsonNumbers(pt.ID)
		}
		docs[i] = doc
	}
	return docs
}

// keyOrdered reports whether p reads in point-id order: unordered, or
// ordered by the key ascending. Qdrant scrolls in that order natively,
// with no payload index.
func keyOrdered(p Plan, key string) bool {
	return len(p.Orders) == emptyLen || len(p.Orders) == singleOrder && p.Orders[firstIndex].Column == key && !p.Orders[firstIndex].Desc
}

// liftKeyset takes a top-level "key > x" condition (keyset pagination,
// ChunkByID) out of where: Qdrant filters cannot compare point ids, but a
// scroll resumes from one.
func liftKeyset(where Node, key string) (Node, any) {
	isAfter := func(n Node) (any, bool) {
		f, ok := n.(Field)
		return f.Value, ok && f.Column == key && f.Op == string(Gt)
	}
	if v, ok := isAfter(where); ok {
		return nil, v
	}
	c, ok := where.(Composite)
	if !ok || c.Or {
		return where, nil
	}
	for i, part := range c.Parts {
		if v, ok := isAfter(part); ok {
			return Composite{Parts: slices.Delete(slices.Clone(c.Parts), i, i+liftedPart)}, v
		}
	}
	return where, nil
}

// search ranks the matching points by distance from p.Vector. Without a
// limit it pages through every match, as an unlimited SQL KNN query
// returns every row.
func (s *QdrantStore) search(ctx context.Context, p Plan, filter map[string]any) ([]map[string]any, error) {
	page := p.Limit
	if page == noLimit {
		page = scrollBatch
	}
	body := map[string]any{qdrantKeyVector: p.Vector.Floats, qdrantKeyLimit: page, qdrantKeyWithPayload: true, qdrantKeyFilter: filter}
	var docs []map[string]any
	for offset := p.Offset; ; offset += page {
		body[qdrantKeyOffset] = offset
		var res qdrantResult[[]qdrantPoint]
		if err := s.do(ctx, http.MethodPost, collectionPath(p.Table, qdrantSearchPath), body, &res); err != nil {
			return nil, err
		}
		docs = append(docs, pointsToDocs(res.Result, p.Key)...)
		if p.Limit > noLimit || len(res.Result) < page {
			return docs, nil
		}
	}
}

// scrollBatch is how many points one scroll request fetches.
const scrollBatch = 256

// scroll reads the points matching filter in p's order, after the point
// id after when it is set, skipping p.Offset and stopping after p.Limit.
// Qdrant's scroll offset is a point id to resume from (inclusive), not a
// count, so the skip happens here; with order_by Qdrant returns no resume
// point, so the read is sized by a count instead.
func (s *QdrantStore) scroll(ctx context.Context, p Plan, filter map[string]any, after any) ([]map[string]any, error) {
	table, key := p.Table, p.Key
	want := noLimit
	if p.Limit > noLimit {
		want = p.Offset + p.Limit
	}
	body := map[string]any{qdrantKeyWithPayload: true, qdrantKeyWithVector: false, qdrantKeyFilter: filter}
	if len(p.Orders) == singleOrder {
		if p.Orders[firstIndex].Desc {
			return nil, &ErrNotTranslatable{Reason: reasonDescendingOrder}
		}
		if p.Orders[firstIndex].Nulls == NullsFirst {
			return nil, &ErrNotTranslatable{Reason: reasonNullsFirst + p.Orders[firstIndex].Column + reasonNullsFirstEnd}
		}
		body[qdrantKeyOrderBy] = p.Orders[firstIndex].Column
		if want == noLimit {
			n, err := s.CountDocs(ctx, p)
			if err != nil || n == noCount {
				return nil, err
			}
			want = int(n)
		}
	}
	skipAfter := after != nil
	if skipAfter {
		body[qdrantKeyOffset] = after
		if want > noLimit {
			want++
		}
	}
	var docs []map[string]any
	for want == noLimit || len(docs) < want {
		batch := scrollBatch
		if want > noLimit {
			batch = min(batch, want-len(docs))
		}
		if len(p.Orders) == singleOrder {
			batch = want
		}
		body[qdrantKeyLimit] = batch
		var res qdrantResult[struct {
			Points []qdrantPoint `json:"points"`
			Next   any           `json:"next_page_offset"`
		}]
		if err := s.do(ctx, http.MethodPost, collectionPath(table, qdrantScrollPath), body, &res); err != nil {
			return nil, err
		}
		docs = append(docs, pointsToDocs(res.Result.Points, key)...)
		if res.Result.Next == nil || len(p.Orders) == singleOrder || len(res.Result.Points) == emptyLen {
			break
		}
		body[qdrantKeyOffset] = res.Result.Next
	}
	if len(p.Orders) == singleOrder && len(docs) < want {
		rest, err := s.missingLast(ctx, p, want-len(docs))
		if err != nil {
			return nil, err
		}
		docs = append(docs, rest...)
	}
	if skipAfter && len(docs) > emptyLen && fmt.Sprint(docs[firstIndex][key]) == fmt.Sprint(after) {
		docs = docs[resumePoint:]
	}
	docs = docs[min(p.Offset, len(docs)):]
	if p.Limit > noLimit && len(docs) > p.Limit {
		docs = docs[:p.Limit]
	}
	return docs, nil
}

// missingLast reads up to n matching points that lack p's order field,
// which Qdrant's order_by leaves out; they sort last, as NULLs do in
// ascending Postgres order.
func (s *QdrantStore) missingLast(ctx context.Context, p Plan, n int) ([]map[string]any, error) {
	parts := []Node{NullTest{Column: p.Orders[firstIndex].Column}}
	if p.Where != nil {
		parts = append(parts, p.Where)
	}
	q := Plan{Table: p.Table, Key: p.Key, Where: Composite{Parts: parts}, Limit: n}
	filter, err := qdrantFilter(q.Where)
	if err != nil {
		return nil, err
	}
	return s.scroll(ctx, q, filter, nil)
}

// InsertDocs stores new points, refusing ids already taken: Qdrant's PUT
// would silently overwrite them. The check and the write are two requests,
// so a concurrent insert of the same id can still win.
func (s *QdrantStore) InsertDocs(ctx context.Context, table, key string, docs []map[string]any) error {
	points, ids, err := qdrantPoints(table, key, docs)
	if err != nil || len(points) == emptyLen {
		return err
	}
	taken, err := s.existingIDs(ctx, table, ids)
	if err != nil {
		return err
	}
	if len(taken) > emptyLen {
		return &DuplicateKeyError{Table: table, Key: key, Err: fmt.Errorf(fmtPointIDsExist, slices.Sorted(maps.Keys(taken)))}
	}
	return s.do(ctx, http.MethodPut, collectionPath(table, qdrantPointsPath+qdrantWait), map[string]any{qdrantKeyPoints: points}, nil)
}

// UpsertDocs inserts new points whole and, for points whose id exists,
// sets only the update columns (and the vector, when it is one of them),
// all in one batch request. Qdrant can only match on the point id.
func (s *QdrantStore) UpsertDocs(ctx context.Context, table, key string, docs []map[string]any, uniqueBy, update []string) error {
	if len(uniqueBy) != singleField || uniqueBy[firstIndex] != key {
		return &ErrNotTranslatable{Reason: fmt.Sprintf(reasonUpsertKey, uniqueBy, key)}
	}
	points, ids, err := qdrantPoints(table, key, docs)
	if err != nil || len(points) == emptyLen {
		return err
	}
	taken, err := s.existingIDs(ctx, table, ids)
	if err != nil {
		return err
	}
	var fresh []map[string]any
	var ops []map[string]any
	for i, pt := range points {
		if !taken[fmt.Sprint(ids[i])] {
			fresh = append(fresh, pt)
			continue
		}
		set := map[string]any{}
		for _, c := range update {
			if v, ok := docs[i][c]; ok && c != key {
				set[c] = v
			}
		}
		changes, err := qdrantChanges(set, map[string]any{qdrantKeyPoints: []any{ids[i]}})
		if err != nil {
			return fmt.Errorf(errFmtQdrantUpsert, table, err)
		}
		ops = append(ops, changes...)
		if vec, ok := pt[qdrantKeyVector].([]float64); ok && slices.ContainsFunc(update, func(c string) bool { _, isVec := vectorOf(docs[i][c]); return isVec }) {
			ops = append(ops, map[string]any{qdrantKeyUpdateVectors: map[string]any{qdrantKeyPoints: []any{map[string]any{qdrantKeyID: ids[i], qdrantKeyVector: vec}}}})
		}
	}
	if len(fresh) > emptyLen {
		ops = append([]map[string]any{{qdrantKeyUpsert: map[string]any{qdrantKeyPoints: fresh}}}, ops...)
	}
	return s.batch(ctx, table, ops)
}

// qdrantPoints converts documents to points, keyed by their key column,
// rejecting a missing or repeated key.
func qdrantPoints(table, key string, docs []map[string]any) ([]map[string]any, []any, error) {
	points := make([]map[string]any, emptyLen, len(docs))
	ids := make([]any, emptyLen, len(docs))
	seen := make(map[string]bool, len(docs))
	for _, doc := range docs {
		id, ok := doc[key]
		if !ok || isZero(id) {
			return nil, nil, fmt.Errorf(errFmtQdrantPointNoKey, table, key)
		}
		if err := qdrantPointID(id); err != nil {
			return nil, nil, fmt.Errorf(errFmtQdrantPointKey, table, key, err)
		}
		if seen[fmt.Sprint(id)] {
			return nil, nil, &DuplicateKeyError{Table: table, Key: key, Err: fmt.Errorf(fmtPointIDRepeats, id)}
		}
		seen[fmt.Sprint(id)] = true
		payload := make(map[string]any, len(doc))
		var vector []float64
		for k, v := range doc {
			// Every column lands in the payload, the key and the vector
			// included: filters match payload fields, not point metadata, so
			// documents must be self-contained to be queryable after a read.
			jv, err := jsonValue(v)
			if err != nil {
				return nil, nil, fmt.Errorf(errFmtQdrantPointField, table, k, err)
			}
			payload[k] = jv
			if f, ok := vectorOf(v); ok {
				vector = f
			}
		}
		pt := map[string]any{qdrantKeyID: id, qdrantKeyPayload: payload, qdrantKeyVector: map[string]any{}}
		if vector != nil {
			pt[qdrantKeyVector] = vector
		}
		points = append(points, pt)
		ids = append(ids, id)
	}
	return points, ids, nil
}

var uuidPattern = regexp.MustCompile(uuidPatternRE)

// qdrantPointID refuses a key Qdrant cannot use as a point id: those are
// UUIDs or unsigned integers, so a ULID or other text key cannot be one.
func qdrantPointID(id any) error {
	switch v := id.(type) {
	case string:
		if uuidPattern.MatchString(v) {
			return nil
		}
	case int, int8, int16, int32, int64:
		if reflect.ValueOf(v).Int() >= minPointID {
			return nil
		}
	case uint, uint8, uint16, uint32, uint64:
		return nil
	}
	return fmt.Errorf(errFmtQdrantPointID, id)
}

// existingIDs reports which of ids are taken, as fmt.Sprint keys.
func (s *QdrantStore) existingIDs(ctx context.Context, table string, ids []any) (map[string]bool, error) {
	var res qdrantResult[[]qdrantPoint]
	body := map[string]any{qdrantKeyIDs: ids, qdrantKeyWithPayload: false, qdrantKeyWithVector: false}
	if err := s.do(ctx, http.MethodPost, collectionPath(table, qdrantPointsPath), body, &res); err != nil {
		return nil, err
	}
	taken := make(map[string]bool, len(res.Result))
	for _, pt := range res.Result {
		taken[fmt.Sprint(jsonNumbers(pt.ID))] = true
	}
	return taken, nil
}

// qdrantChanges are the batch operations setting the non-nil values of set
// and deleting the keys set clears, on the points selector picks.
func qdrantChanges(set map[string]any, selector map[string]any) ([]map[string]any, error) {
	payload := map[string]any{}
	var cleared []string
	for _, k := range sortedKeys(set) {
		jv, err := jsonValue(set[k])
		if err != nil {
			return nil, fmt.Errorf(errFmtField, k, err)
		}
		if jv == nil {
			cleared = append(cleared, k)
		} else {
			payload[k] = jv
		}
	}
	var ops []map[string]any
	if len(payload) > emptyLen {
		op := maps.Clone(selector)
		op[qdrantKeyPayload] = payload
		ops = append(ops, map[string]any{qdrantKeySetPayload: op})
	}
	if len(cleared) > emptyLen {
		op := maps.Clone(selector)
		op[qdrantKeyKeys] = cleared
		ops = append(ops, map[string]any{qdrantKeyDeletePayload: op})
	}
	return ops, nil
}

func (s *QdrantStore) batch(ctx context.Context, table string, ops []map[string]any) error {
	if len(ops) == emptyLen {
		return nil
	}
	return s.do(ctx, http.MethodPost, collectionPath(table, qdrantBatchPath+qdrantWait), map[string]any{qdrantKeyOperations: ops}, nil)
}

// UpdateDocs sets payload fields on the matching points; a vector value
// also replaces those points' vector, which search reads instead of the
// payload copy.
func (s *QdrantStore) UpdateDocs(ctx context.Context, p Plan, u DocUpdate) (int64, error) {
	table := p.Table
	if p.Vector != nil {
		return noCount, &ErrNotTranslatable{Reason: reasonUpdateByVector}
	}
	if len(u.Inc) > emptyLen {
		return noCount, &ErrNotTranslatable{Reason: reasonQdrantIncrements}
	}
	filter, err := qdrantFilter(p.Where)
	if err != nil {
		return noCount, err
	}
	n, err := s.CountDocs(ctx, p)
	if err != nil {
		return noCount, err
	}
	ops, err := qdrantChanges(u.Set, map[string]any{qdrantKeyFilter: filter})
	if err != nil {
		return noCount, fmt.Errorf(errFmtQdrantUpdate, table, err)
	}
	for _, k := range sortedKeys(u.Set) {
		vec, ok := vectorOf(u.Set[k])
		if !ok {
			continue
		}
		docs, err := s.FindDocs(ctx, Plan{Table: table, Key: p.Key, Columns: []string{p.Key}, Where: p.Where})
		if err != nil {
			return noCount, err
		}
		points := make([]any, len(docs))
		for i, d := range docs {
			points[i] = map[string]any{qdrantKeyID: d[p.Key], qdrantKeyVector: vec}
		}
		if len(points) > emptyLen {
			ops = append([]map[string]any{{qdrantKeyUpdateVectors: map[string]any{qdrantKeyPoints: points}}}, ops...)
		}
	}
	if err := s.batch(ctx, table, ops); err != nil {
		return noCount, err
	}
	return n, nil
}

func (s *QdrantStore) DeleteDocs(ctx context.Context, p Plan) (int64, error) {
	if p.Vector != nil {
		return noCount, &ErrNotTranslatable{Reason: reasonDeleteByVector}
	}
	filter, err := qdrantFilter(p.Where)
	if err != nil {
		return noCount, err
	}
	n, err := s.CountDocs(ctx, p)
	if err != nil {
		return noCount, err
	}
	body := map[string]any{qdrantKeyFilter: filter}
	if err := s.do(ctx, http.MethodPost, collectionPath(p.Table, qdrantDeletePath+qdrantWait), body, nil); err != nil {
		return noCount, err
	}
	return n, nil
}

// AggregateDocs is refused: Qdrant has no server-side aggregation, and
// summing by scrolling every point would hide an unbounded scan.
func (s *QdrantStore) AggregateDocs(context.Context, Plan, Aggregate, string) (any, error) {
	return nil, &ErrNotTranslatable{Reason: reasonQdrantAggregates}
}

func (s *QdrantStore) CountDocs(ctx context.Context, p Plan) (int64, error) {
	filter, err := qdrantFilter(p.Where)
	if err != nil {
		return noCount, err
	}
	body := map[string]any{qdrantKeyExact: true, qdrantKeyFilter: filter}
	var res qdrantResult[struct {
		Count int64 `json:"count"`
	}]
	if err := s.do(ctx, http.MethodPost, collectionPath(p.Table, qdrantCountPath), body, &res); err != nil {
		return noCount, err
	}
	return res.Result.Count, nil
}

// qdrantTime is fixed-width RFC 3339 in UTC, so equal instants are equal
// strings and string order is time order.
const qdrantTime = "2006-01-02T15:04:05.000000000Z"

// jsonValue converts a value to its JSON representation for payloads. A
// driver.Valuer's error is returned, never papered over: Encrypted fails
// that way without a key, and storing the value as-is would write it in
// plain text.
func jsonValue(v any) (any, error) {
	switch x := v.(type) {
	case nil, string, bool, int, int32, int64, uint, uint32, uint64, float64, []any, map[string]any:
		return v, nil
	case []byte:
		return nil, &ErrNotTranslatable{Reason: reasonQdrantBinary}
	case time.Time:
		return x.UTC().Format(qdrantTime), nil
	case *time.Time:
		if x == nil {
			return nil, nil
		}
		return x.UTC().Format(qdrantTime), nil
	case driver.Valuer:
		raw, err := x.Value()
		if err != nil {
			return nil, fmt.Errorf(errFmtConverting, v, err)
		}
		return jsonValue(raw)
	}
	return v, nil
}

// qdrantFilter compiles a plan condition to a Qdrant filter object; the
// shapes Qdrant cannot express (LIKE) are refused.
func qdrantFilter(n Node) (map[string]any, error) {
	if n == nil {
		return map[string]any{}, nil
	}
	return qdrantCompile(lowerNegations(n, false))
}

// qdrantNever matches no point.
func qdrantNever() map[string]any {
	return map[string]any{qdrantKeyMust: []any{map[string]any{qdrantKeyHasID: []any{}}}}
}

// qdrantExcluding is a filter matching neither cond nor points whose
// column is null or missing, which SQL's negations never match.
func qdrantExcluding(column string, cond map[string]any) map[string]any {
	return map[string]any{qdrantKeyMustNot: []any{cond, map[string]any{qdrantKeyIsEmpty: map[string]any{qdrantKeyKey: column}}}}
}

// qdrantCompile compiles a negation-lowered condition into a filter;
// compound conditions nest, since a filter is itself a Qdrant condition.
func qdrantCompile(n Node) (map[string]any, error) {
	must := func(cond map[string]any) map[string]any { return map[string]any{qdrantKeyMust: []any{cond}} }
	switch c := n.(type) {
	case Field:
		v, err := jsonValue(c.Value)
		if err != nil {
			return nil, err
		}
		if v == nil {
			return qdrantNever(), nil
		}
		switch c.Op {
		case string(Eq):
			return must(matchCond(c.Column, v)), nil
		case string(Neq), string(neqAlias):
			return qdrantExcluding(c.Column, matchCond(c.Column, v)), nil
		case string(Gt), string(Gte), string(Lt), string(Lte):
			return must(map[string]any{qdrantKeyKey: c.Column, qdrantKeyRange: map[string]any{rangeOp(c.Op): v}}), nil
		}
		return nil, &ErrNotTranslatable{Reason: reasonOperator + c.Op + onQdrant}
	case List:
		if len(c.Values) == emptyLen {
			if c.Not {
				return map[string]any{}, nil
			}
			return qdrantNever(), nil
		}
		vals := make([]any, len(c.Values))
		for i, v := range c.Values {
			var err error
			if vals[i], err = jsonValue(v); err != nil {
				return nil, err
			}
		}
		cond := map[string]any{qdrantKeyKey: c.Column, qdrantKeyMatch: map[string]any{qdrantKeyAny: vals}}
		if c.Not {
			return qdrantExcluding(c.Column, cond), nil
		}
		return must(cond), nil
	case Range:
		lo, err := jsonValue(c.Lo)
		if err != nil {
			return nil, err
		}
		hi, err := jsonValue(c.Hi)
		if err != nil {
			return nil, err
		}
		cond := map[string]any{qdrantKeyKey: c.Column, qdrantKeyRange: map[string]any{qdrantRangeGte: lo, qdrantRangeLte: hi}}
		if c.Not {
			return qdrantExcluding(c.Column, cond), nil
		}
		return must(cond), nil
	case NullTest:
		empty := map[string]any{qdrantKeyIsEmpty: map[string]any{qdrantKeyKey: c.Column}}
		if c.Not {
			return map[string]any{qdrantKeyMustNot: []any{empty}}, nil
		}
		return must(empty), nil
	case Composite:
		parts := make([]any, emptyLen, len(c.Parts))
		for _, p := range c.Parts {
			sub, err := qdrantCompile(p)
			if err != nil {
				return nil, err
			}
			if len(sub) == emptyLen {
				if c.Or {
					return map[string]any{}, nil
				}
				continue
			}
			parts = append(parts, sub)
		}
		switch {
		case len(parts) == emptyLen && c.Or:
			return qdrantNever(), nil
		case len(parts) == emptyLen:
			return map[string]any{}, nil
		case c.Or:
			return map[string]any{qdrantKeyShould: parts}, nil
		}
		return map[string]any{qdrantKeyMust: parts}, nil
	case Negate:
		return nil, &ErrNotTranslatable{Reason: reasonNegating + onQdrant}
	case notTranslatable:
		return nil, &ErrNotTranslatable{Reason: reasonConditionsOn + c.reason + onQdrant}
	}
	return nil, &ErrNotTranslatable{Reason: reasonThisCondition + onQdrant}
}

func matchCond(column string, v any) map[string]any {
	return map[string]any{qdrantKeyKey: column, qdrantKeyMatch: map[string]any{qdrantKeyValue: v}}
}

func rangeOp(op string) string {
	return map[string]string{string(Gt): qdrantRangeGt, string(Gte): qdrantRangeGte, string(Lt): qdrantRangeLt, string(Lte): qdrantRangeLte}[op]
}
