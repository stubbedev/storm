package main

import (
	"cmp"
	"errors"
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/stubbedev/storm/orm"
)

const (
	ormImport     = "github.com/stubbedev/storm/orm"
	ormModel      = "Model"
	ormTable      = "Table"
	commentMarker = "//"
	directive     = "orm:table"
	selector      = "."
	wordSeparator = "_"
	listJoin      = ", "
	invalidType   = "invalid type"
)

const (
	emptyLen  = 0
	notFound  = -1
	initialAt = 1
)

const (
	errPrefix       = "ormgen: "
	errFmtCause     = "%v"
	errFmtModel     = errPrefix + "%s: %s: %s"
	errFmtAt        = errPrefix + "%s: %w"
	errFmtGrouped   = errPrefix + "%s: %q is above a grouped type declaration; put it on the struct it describes"
	errNoModels     = errPrefix + "no " + commentMarker + directive + " structs found"
	errFmtTwoDirs   = "two directives, %q and %q, on one declaration"
	errTypeParams   = "a model cannot have type parameters"
	errFmtOnAlias   = "%q is on a type alias; put it on the struct"
	errFmtNotType   = "not a type of package %s"
	errFmtNotStruct = "%q is on a %s, not a struct"
	errFmtSchemaID  = "table %q gives the schema name %q, which is not a Go identifier; set schema=<Name>"
	errFmtSchemaIs  = "the schema name %s is the struct's name; set schema=<Name>"
)

const (
	varSuffix           = "Table"
	schemaSuffix        = "Schema"
	querySuffix         = "Query"
	tableNameSuffix     = "Name"
	connectionSuffix    = "Connection"
	morphSuffix         = "MorphAlias"
	timePrecisionSuffix = "TimePrecision"
	columnSuffix        = "Column"
	indexSuffix         = "Field"
)

type model struct {
	Struct, Table, Schema, Var           string
	SchemaType, Query                    string
	KeyGen, KeyType, ModelPath           string
	TableConst, ConnectionConst          string
	MorphConst, TimePrecisionConst       string
	Key, CreatedAt, UpdatedAt, DeletedAt *field
	Fields                               []field
	Constants                            []constant

	pos  token.Position
	typ  *types.Struct
	opts options
}

type field struct {
	Name, Path, Column, Type string
	ColumnConst, IndexConst  string
	PK, Virtual, NullZero    bool

	typ types.Type
}

type constant struct {
	Name, Literal string
}

type options struct {
	table, key, keyType, connection, morph, schema string
	timePrecision                                  int
	timestamps, softDeletes                        bool
}

// modelError locates a model's error at its declaration.
func modelError(pos token.Position, name string, format string, args ...any) error {
	return fmt.Errorf(errFmtModel, pos, name, fmt.Sprintf(format, args...))
}

// models reads every //orm:table struct of the package into a model,
// validated against each other and against the package's own names.
func models(l loaded, imports *imports) ([]model, error) {
	var ms []model
	for _, file := range l.files {
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.TYPE {
				continue
			}
			if text, found, err := findDirective(gen.Doc); err != nil {
				return nil, fmt.Errorf(errFmtAt, l.fset.Position(gen.Pos()), err)
			} else if found && gen.Lparen.IsValid() {
				return nil, fmt.Errorf(errFmtGrouped, l.fset.Position(gen.Pos()), text)
			}
			for _, spec := range gen.Specs {
				ts, ok := spec.(*ast.TypeSpec)
				if !ok {
					continue
				}
				doc := ts.Doc
				if doc == nil && !gen.Lparen.IsValid() {
					doc = gen.Doc
				}
				text, found, err := findDirective(doc)
				if err != nil || !found {
					if err != nil {
						return nil, fmt.Errorf(errFmtAt, l.fset.Position(ts.Pos()), err)
					}
					continue
				}
				m, err := declared(l, ts, text)
				if err != nil {
					return nil, err
				}
				ms = append(ms, m)
			}
		}
	}
	if len(ms) == emptyLen {
		return nil, errors.New(errNoModels)
	}
	members, err := tableMembers(l.pkg)
	if err != nil {
		return nil, err
	}
	for i := range ms {
		if err := ms[i].build(members); err != nil {
			return nil, err
		}
	}
	if err := checkNames(l, ms); err != nil {
		return nil, err
	}
	for _, m := range ms {
		imports.reserve(m.generated()...)
	}
	for i := range ms {
		ms[i].resolveTypes(imports)
	}
	slices.SortFunc(ms, func(a, b model) int { return strings.Compare(a.Struct, b.Struct) })
	return ms, nil
}

const (
	noDirective = ""
	noOptions   = ""
	firstByte   = 0
)

// findDirective returns the //orm:table line of doc; a second one is an
// error rather than ignored.
func findDirective(doc *ast.CommentGroup) (string, bool, error) {
	if doc == nil {
		return noDirective, false, nil
	}
	var found string
	for _, c := range doc.List {
		rest, ok := strings.CutPrefix(c.Text, commentMarker+directive)
		if !ok || rest != noOptions && !unicode.IsSpace(rune(rest[firstByte])) {
			continue
		}
		if found != noDirective {
			return noDirective, false, fmt.Errorf(errFmtTwoDirs, found, c.Text)
		}
		found = c.Text
	}
	return found, found != noDirective, nil
}

// declared builds the parts of a model its declaration fixes: the struct,
// its directive and the names it generates.
func declared(l loaded, ts *ast.TypeSpec, text string) (model, error) {
	pos := l.fset.Position(ts.Pos())
	name := ts.Name.Name
	m := model{Struct: name, pos: pos}
	if ts.TypeParams != nil {
		return m, modelError(pos, name, errTypeParams)
	}
	if ts.Assign.IsValid() {
		return m, modelError(pos, name, errFmtOnAlias, text)
	}
	obj, ok := l.pkg.Scope().Lookup(name).(*types.TypeName)
	if !ok {
		return m, modelError(pos, name, errFmtNotType, l.pkg.Path())
	}
	if m.typ, ok = obj.Type().Underlying().(*types.Struct); !ok {
		return m, modelError(pos, name, errFmtNotStruct, text, obj.Type().Underlying())
	}
	opts, err := parseDirective(text)
	if err != nil {
		return m, modelError(pos, name, errFmtCause, err)
	}
	m.opts = opts
	m.Table = opts.table
	m.Schema = cmp.Or(opts.schema, camel(opts.table))
	if !token.IsIdentifier(m.Schema) {
		return m, modelError(pos, name, errFmtSchemaID, opts.table, m.Schema)
	}
	if m.Schema == name {
		return m, modelError(pos, name, errFmtSchemaIs, m.Schema)
	}
	m.Var = strings.ToLower(m.Schema[:initialAt]) + m.Schema[initialAt:] + varSuffix
	m.SchemaType = m.Schema + schemaSuffix
	m.Query = name + querySuffix
	return m, nil
}

const (
	optKey           = "key"
	optKeyType       = "key_type"
	optConnection    = "connection"
	optMorph         = "morph"
	optSchema        = "schema"
	optTimestamps    = "timestamps"
	optSoftDeletes   = "soft_deletes"
	optTimePrecision = "time_precision"
	optionAssign     = "="
	noValue          = ""
	tableArg         = 0
	firstOptionArg   = 1
	minTimePrecision = 0
	maxTimePrecision = 9
)

const (
	errFmtNoTable       = "%q names no table"
	errFmtTableOptions  = "%q names no table before its options"
	errFmtOptionTwice   = "option %s is given twice"
	errFmtOptionValue   = "option %s needs a value: %s=<value>"
	errFmtOptionBool    = "option %s takes true or false, not %q"
	errFmtTimePrecision = optTimePrecision + " must be 0 to 9, got %q"
	errFmtUnknownOption = "unknown option %q (known: %s)"
)

// parseDirective reads "//orm:table <name> [key=value | flag]...".
func parseDirective(text string) (options, error) {
	args := strings.Fields(strings.TrimPrefix(text, commentMarker+directive))
	if len(args) == emptyLen {
		return options{}, fmt.Errorf(errFmtNoTable, text)
	}
	o := options{table: args[tableArg], timestamps: true}
	if strings.Contains(o.table, optionAssign) {
		return o, fmt.Errorf(errFmtTableOptions, text)
	}
	values := map[string]*string{optKey: &o.key, optKeyType: &o.keyType, optConnection: &o.connection, optMorph: &o.morph, optSchema: &o.schema}
	flags := map[string]*bool{optTimestamps: &o.timestamps, optSoftDeletes: &o.softDeletes}
	known := append(slices.Collect(maps.Keys(values)), slices.Collect(maps.Keys(flags))...)
	known = append(known, optTimePrecision)
	slices.Sort(known)
	seen := map[string]bool{}
	for _, arg := range args[firstOptionArg:] {
		key, val, hasVal := strings.Cut(arg, optionAssign)
		if seen[key] {
			return o, fmt.Errorf(errFmtOptionTwice, key)
		}
		seen[key] = true
		switch dst, flag := values[key], flags[key]; {
		case dst != nil:
			if val == noValue {
				return o, fmt.Errorf(errFmtOptionValue, key, key)
			}
			*dst = val
		case flag != nil:
			if !hasVal {
				*flag = true
				continue
			}
			b, err := strconv.ParseBool(val)
			if err != nil {
				return o, fmt.Errorf(errFmtOptionBool, key, val)
			}
			*flag = b
		case key == optTimePrecision:
			n, err := strconv.Atoi(val)
			if err != nil || n < minTimePrecision || n > maxTimePrecision {
				return o, fmt.Errorf(errFmtTimePrecision, val)
			}
			o.timePrecision = n
		default:
			return o, fmt.Errorf(errFmtUnknownOption, key, strings.Join(known, listJoin))
		}
	}
	return o, nil
}

func (m model) generated() []string {
	names := []string{m.Schema, m.Var, m.SchemaType, m.Query}
	for _, c := range m.Constants {
		names = append(names, c.Name)
	}
	for _, f := range m.Fields {
		names = append(names, f.IndexConst)
	}
	return names
}

const (
	errFmtGeneratedTwice = "generates %s, which %s generates too; set schema=<Name> on one of them"
	errFmtDeclared       = "generates %s, which the package already declares at %s"
)

// checkNames refuses generated names that collide with each other or with
// what the package already declares.
func checkNames(l loaded, ms []model) error {
	owner := map[string]string{}
	for _, m := range ms {
		for _, name := range m.generated() {
			if other, ok := owner[name]; ok {
				return modelError(m.pos, m.Struct, errFmtGeneratedTwice, name, other)
			}
			owner[name] = m.Struct
			if obj := l.pkg.Scope().Lookup(name); obj != nil {
				return modelError(m.pos, m.Struct, errFmtDeclared, name, l.fset.Position(obj.Pos()))
			}
		}
	}
	return nil
}

const (
	errFmtNoORMImport = errPrefix + "package %s does not import %s"
	errFmtNoTableType = errPrefix + "%s declares no " + ormTable + " type"
	errFmtTableNamed  = errPrefix + "%s." + ormTable + " is not a named type"
)

// tableMembers names the embedded Table field of the generated schema
// struct and the methods it promotes from *orm.Table (Find, Where, ...),
// which a column field must not shadow. Table's fields may be shadowed:
// Countries.Name is the column, Countries.Table.Name the table's name.
func tableMembers(pkg *types.Package) (map[string]bool, error) {
	i := slices.IndexFunc(pkg.Imports(), func(p *types.Package) bool { return p.Path() == ormImport })
	if i == notFound {
		return nil, fmt.Errorf(errFmtNoORMImport, pkg.Path(), ormImport)
	}
	table, ok := pkg.Imports()[i].Scope().Lookup(ormTable).(*types.TypeName)
	if !ok {
		return nil, fmt.Errorf(errFmtNoTableType, ormImport)
	}
	named, ok := table.Type().(*types.Named)
	if !ok {
		return nil, fmt.Errorf(errFmtTableNamed, ormImport)
	}
	members := map[string]bool{ormTable: true}
	for m := range named.Methods() {
		members[m.Name()] = true
	}
	return members, nil
}

const (
	noModelPath = ""
	noOption    = ""
	noKeyType   = "NoKey"
)

const (
	errNoModel          = "must embed orm.Model"
	errNoFields         = "has no db-tagged fields"
	errFmtFieldClash    = "field %s clashes with %s of the generated %s, promoted from orm.Table; rename the field"
	errFmtFieldTwice    = "two column fields are named %s"
	errFmtColumnTwice   = "two fields are tagged db:%q"
	errSoftDeletesNeeds = optSoftDeletes + " needs a " + orm.DeletedAtColumn + " column"
)

// build reads m's fields and settles its key, timestamps and soft deletes.
func (m *model) build(members map[string]bool) error {
	fail := func(format string, args ...any) error { return modelError(m.pos, m.Struct, format, args...) }
	if err := m.walk(m.typ, topLevel); err != nil {
		return err
	}
	if m.ModelPath == noModelPath {
		return fail(errNoModel)
	}
	if len(m.Fields) == emptyLen {
		return fail(errNoFields)
	}
	names, columns := map[string]bool{}, map[string]bool{}
	for _, f := range m.Fields {
		switch {
		case members[f.Name]:
			return fail(errFmtFieldClash, f.Name, f.Name, m.SchemaType)
		case names[f.Name]:
			return fail(errFmtFieldTwice, f.Name)
		case columns[f.Column]:
			return fail(errFmtColumnTwice, f.Column)
		}
		names[f.Name], columns[f.Column] = true, true
	}
	if err := m.settleKey(); err != nil {
		return fail(errFmtCause, err)
	}
	if m.opts.timestamps {
		m.CreatedAt, m.UpdatedAt = m.stored(orm.CreatedAtColumn), m.stored(orm.UpdatedAtColumn)
	}
	if m.opts.softDeletes {
		if m.DeletedAt = m.stored(orm.DeletedAtColumn); m.DeletedAt == nil {
			return fail(errSoftDeletesNeeds)
		}
	}
	m.TableConst = m.declare(tableNameSuffix, strconv.Quote(m.Table))
	if m.opts.connection != noOption {
		m.ConnectionConst = m.declare(connectionSuffix, strconv.Quote(m.opts.connection))
	}
	if m.opts.morph != noOption {
		m.MorphConst = m.declare(morphSuffix, strconv.Quote(m.opts.morph))
	}
	if m.opts.timePrecision != minTimePrecision {
		m.TimePrecisionConst = m.declare(timePrecisionSuffix, strconv.Itoa(m.opts.timePrecision))
	}
	for i := range m.Fields {
		f := &m.Fields[i]
		f.ColumnConst = m.declare(f.Name+columnSuffix, strconv.Quote(f.Column))
		f.IndexConst = m.Var + f.Name + indexSuffix
	}
	return nil
}

func (m *model) declare(suffix, literal string) string {
	name := m.Var + suffix
	m.Constants = append(m.Constants, constant{Name: name, Literal: literal})
	return name
}

func (m *model) resolveTypes(imports *imports) {
	for i := range m.Fields {
		m.Fields[i].Type = imports.typeString(m.Fields[i].typ)
	}
	m.KeyType = imports.orm() + selector + noKeyType
	if m.Key != nil {
		m.KeyType = imports.typeString(m.Key.typ)
	}
}

const (
	topLevel = ""
	tagSkip  = "-"
)

const (
	errFmtModelTwice  = "embeds orm.Model twice, at %s and %s"
	errFmtEmbeddedPtr = "embedded %s is a pointer, which may be nil; embed the struct to give it columns, or tag it " +
		orm.ColumnTag + ":\"" + tagSkip + "\""
	errFmtField     = "field %s: %v"
	errFmtFieldType = "field %s: its type %s does not type-check"
)

// walk collects the db-tagged fields of st, following embedded structs.
func (m *model) walk(st *types.Struct, path string) error {
	fail := func(format string, args ...any) error { return modelError(m.pos, m.Struct, format, args...) }
	for i := range st.NumFields() {
		f := st.Field(i)
		fieldPath := f.Name()
		if path != topLevel {
			fieldPath = path + selector + f.Name()
		}
		db, tagged := reflect.StructTag(st.Tag(i)).Lookup(orm.ColumnTag)
		if f.Embedded() && !tagged {
			switch t := f.Type().(type) {
			case *types.Named:
				if isORMModel(t) {
					if m.ModelPath != noModelPath {
						return fail(errFmtModelTwice, m.ModelPath, fieldPath)
					}
					m.ModelPath = fieldPath
					continue
				}
				if inner, ok := t.Underlying().(*types.Struct); ok {
					if err := m.walk(inner, fieldPath); err != nil {
						return err
					}
				}
			case *types.Pointer:
				return fail(errFmtEmbeddedPtr, fieldPath)
			}
			continue
		}
		if !tagged || db == tagSkip {
			continue
		}
		fd, err := parseTag(db)
		if err != nil {
			return fail(errFmtField, fieldPath, err)
		}
		if strings.Contains(types.TypeString(f.Type(), nil), invalidType) {
			return fail(errFmtFieldType, fieldPath, types.TypeString(f.Type(), nil))
		}
		fd.Name, fd.Path, fd.typ = f.Name(), fieldPath, f.Type()
		m.Fields = append(m.Fields, fd)
	}
	return nil
}

func isORMModel(t *types.Named) bool {
	obj := t.Obj()
	return obj.Pkg() != nil && obj.Pkg().Path() == ormImport && obj.Name() == ormModel
}

const (
	tagSeparator    = ","
	tagPK           = "pk"
	tagVirtual      = "virtual"
	tagNullZero     = "nullzero"
	columnPart      = 0
	firstOptionPart = 1
	noColumn        = ""
)

const (
	errFmtTagColumn  = orm.ColumnTag + ":%q needs a column name without spaces before its options"
	errFmtTagUnknown = orm.ColumnTag + ":%q has unknown option %q (known: %s)"
	errFmtTagTwice   = orm.ColumnTag + ":%q gives %s twice"
	errFmtTagVirtual = orm.ColumnTag + ":%q: a virtual column is never written, so it can be neither " + tagPK + " nor " + tagNullZero
)

// parseTag reads a db tag: "column[,pk][,virtual][,nullzero]".
func parseTag(db string) (field, error) {
	parts := strings.Split(db, tagSeparator)
	f := field{Column: parts[columnPart]}
	if f.Column == noColumn || strings.ContainsFunc(f.Column, unicode.IsSpace) {
		return f, fmt.Errorf(errFmtTagColumn, db)
	}
	options := map[string]*bool{tagPK: &f.PK, tagVirtual: &f.Virtual, tagNullZero: &f.NullZero}
	for _, raw := range parts[firstOptionPart:] {
		opt := strings.TrimSpace(raw)
		dst, ok := options[opt]
		switch {
		case !ok:
			return f, fmt.Errorf(errFmtTagUnknown, db, opt, strings.Join(slices.Sorted(maps.Keys(options)), listJoin))
		case *dst:
			return f, fmt.Errorf(errFmtTagTwice, db, opt)
		}
		*dst = true
	}
	if f.Virtual && (f.PK || f.NullZero) {
		return f, fmt.Errorf(errFmtTagVirtual, db)
	}
	return f, nil
}

func (m model) Persisted() []field {
	return slices.DeleteFunc(slices.Clone(m.Fields), func(f field) bool { return f.Virtual })
}

func (m model) Virtuals() []field {
	return slices.DeleteFunc(slices.Clone(m.Fields), func(f field) bool { return !f.Virtual })
}

func (m model) Accessors() []field { return slices.Concat(m.Persisted(), m.Virtuals()) }

// stored returns the field m stores column in.
func (m *model) stored(column string) *field {
	i := slices.IndexFunc(m.Fields, func(f field) bool { return f.Column == column && !f.Virtual })
	if i == notFound {
		return nil
	}
	return &m.Fields[i]
}

const (
	keyTypeIncrements   = "increments"
	keyTypeUUID         = "uuid"
	keyTypeULID         = "ulid"
	keyTypeManual       = "manual"
	keyGenAutoIncrement = "KeyAutoIncrement"
	keyGenUUID          = "KeyUUID"
	keyGenULID          = "KeyULID"
	keyGenManual        = "KeyManual"
	noKey               = ""
	defaultKeyType      = ""
	onlyKey             = 1
	onlyKeyAt           = 0
)

const (
	errFmtManyPKs        = "columns %s are all tagged " + tagPK + "; a model has one primary key"
	errFmtKeyDisagrees   = optKey + "=%s disagrees with the " + tagPK + " tag on %s"
	errFmtKeyTypeNoKey   = optKeyType + "=%s needs a primary key column"
	errFmtKeyNotFound    = "primary key column %q not found"
	errFmtIncrementsKind = optKeyType + "=" + keyTypeIncrements + " needs an integer key, and %s is %s"
	errFmtUnknownKeyType = "unknown " + optKeyType + " %q (known: %s)"
)

var keyGens = map[string]string{
	keyTypeIncrements: keyGenAutoIncrement,
	keyTypeUUID:       keyGenUUID,
	keyTypeULID:       keyGenULID,
	keyTypeManual:     keyGenManual,
}

// settleKey picks the primary key from key=, a pk tag or an id column, and
// how it is generated from key_type= or its Go type.
func (m *model) settleKey() error {
	var tagged []string
	for _, f := range m.Fields {
		if f.PK {
			tagged = append(tagged, f.Column)
		}
	}
	key := noKey
	switch {
	case len(tagged) > onlyKey:
		return fmt.Errorf(errFmtManyPKs, strings.Join(tagged, listJoin))
	case m.opts.key != noKey && len(tagged) == onlyKey && tagged[onlyKeyAt] != m.opts.key:
		return fmt.Errorf(errFmtKeyDisagrees, m.opts.key, tagged[onlyKeyAt])
	case m.opts.key != noKey:
		key = m.opts.key
	case len(tagged) == onlyKey:
		key = tagged[onlyKeyAt]
	default:
		m.Key = m.stored(orm.DefaultKey)
	}
	if key != noKey {
		if m.Key = m.stored(key); m.Key == nil {
			return fmt.Errorf(errFmtKeyNotFound, key)
		}
	}
	if m.Key == nil {
		if m.opts.keyType != defaultKeyType {
			return fmt.Errorf(errFmtKeyTypeNoKey, m.opts.keyType)
		}
		return nil
	}
	basic, _ := m.Key.typ.Underlying().(*types.Basic)
	integer := basic != nil && basic.Info()&types.IsInteger == types.IsInteger
	switch gen, ok := keyGens[m.opts.keyType]; {
	case m.opts.keyType == defaultKeyType:
		m.KeyGen = map[bool]string{true: keyGenAutoIncrement, false: keyGenManual}[integer]
	case !ok:
		return fmt.Errorf(errFmtUnknownKeyType, m.opts.keyType, strings.Join(slices.Sorted(maps.Keys(keyGens)), listJoin))
	case m.opts.keyType == keyTypeIncrements && !integer:
		return fmt.Errorf(errFmtIncrementsKind, m.Key.Path, m.Key.typ)
	default:
		m.KeyGen = gen
	}
	return nil
}

const emptyPart = ""

func camel(s string) string {
	var b strings.Builder
	for part := range strings.SplitSeq(s, wordSeparator) {
		if part != emptyPart {
			b.WriteString(strings.ToUpper(part[:initialAt]))
			b.WriteString(part[initialAt:])
		}
	}
	return b.String()
}
