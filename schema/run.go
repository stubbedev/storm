package schema

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"go/token"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"text/template"
	"time"

	"github.com/stubbedev/storm/orm"
)

// Run implements an artisan-style migration CLI. A project's cmd/migrate is:
//
//	func main() {
//		orm.Open(orm.DefaultConnection, "sqlite", "file:app.db")
//		err := schema.Run(context.Background(), schema.NewMigrator(), os.Args[1:], os.Stdout)
//		...
//	}
//
// Commands:
//
//	migrate [-step] [-pretend] [-isolated]
//	                              run pending migrations; -isolated holds a
//	                              lock so concurrent deploys run them once
//	install                       create the migrations table
//	rollback [-steps N] [-batch B]
//	                              revert the last batch, N migrations or batch B
//	reset                         revert all migrations
//	refresh [-steps N] [-seed]    revert all (or N) migrations, migrate again
//	fresh [-seed] [-drop-views]   drop all tables (and views), migrate (and seed)
//	wipe [-drop-views]            drop all tables (and views) (db:wipe)
//	status                        list migrations and whether they ran
//	db:seed [-class X]            run every seeder (or just X)
//	make <name>                   scaffold a migration file
//	make:migration <name>         scaffold a migration file
//	make:seeder <name>            scaffold a seeder file
//	make:model <name>             scaffold a model struct
func Run(ctx context.Context, m *Migrator, args []string, out io.Writer) error {
	if len(args) == emptyLen {
		args = []string{cliMigrate}
	}
	cmd, rest := strings.TrimPrefix(args[firstItem], cliMigratePrefix), args[nextItem:]
	head, sub, _ := strings.Cut(cmd, commandSeparator)
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(out)
	step := fs.Bool(flagStep, false, usageStep)
	pretend := fs.Bool(flagPretend, false, usagePretend)
	steps := fs.Int(flagSteps, noSteps, usageSteps)
	batch := fs.Int(flagBatch, noBatch, usageBatch)
	isolated := fs.Bool(flagIsolated, false, usageIsolated)
	dropViews := fs.Bool(flagDropViews, false, usageDropViews)
	seed := fs.Bool(flagSeed, false, usageSeed)
	class := fs.String(flagClass, noName, usageClass)
	dir := fs.String(flagDir, defaultScaffoldDir, usageDir)
	pkg := fs.String(flagPackage, defaultScaffoldPackage, usagePackage)
	database := fs.String(flagDatabase, noName, usageDatabase)
	// Allow flags after positional args (make <name> -dir x).
	var positional []string
	for len(rest) > emptyLen {
		if err := fs.Parse(rest); err != nil {
			return err
		}
		if rest = fs.Args(); len(rest) > emptyLen {
			positional, rest = append(positional, rest[firstItem]), rest[nextItem:]
		}
	}

	if err := checkCommand(fs, head, sub); err != nil {
		return err
	}
	if *database != noName || *dropViews {
		c := *m
		c.Connection = cmp.Or(*database, c.Connection)
		c.DropViews = c.DropViews || *dropViews
		m = &c
	}
	report := func(verb string, names []string, err error) error {
		for _, n := range names {
			fmt.Fprintf(out, reportFmtVerb, verb, n)
		}
		if len(names) == emptyLen && err == nil {
			fmt.Fprintln(out, msgNothingToDo)
		}
		return err
	}

	seedConn := cmp.Or(m.conn(), orm.DefaultConnection)
	if *database != noName {
		seedConn = *database
	}
	var names []string
	if *class != noName {
		names = []string{*class}
	}

	switch head {
	case cliMigrate:
		if *pretend {
			pending, err := m.Pretend(ctx)
			for _, p := range pending {
				fmt.Fprintf(out, reportFmtPretend, p.Name, strings.Join(p.Statements, statementTerminator))
			}
			return err
		}
		migrate := func(ctx context.Context) error {
			ran, err := m.Migrate(ctx, *step)
			if err := report(verbMigrated, ran, err); err != nil || !*seed {
				return err
			}
			return SeedReportOn(ctx, out, seedConn, names...)
		}
		if !*isolated {
			return migrate(ctx)
		}
		err := m.Isolated(ctx, migrate)
		if errors.Is(err, ErrMigrationLocked) {
			fmt.Fprintln(out, msgLocked)
			return nil
		}
		return err
	case cliInstall:
		if err := m.Install(ctx); err != nil {
			return err
		}
		fmt.Fprintln(out, msgInstalled)
		return nil
	case cliRollback:
		if *batch > noBatch {
			ran, err := m.RollbackBatch(ctx, *batch)
			return report(verbRolledBack, ran, err)
		}
		ran, err := m.Rollback(ctx, *steps)
		return report(verbRolledBack, ran, err)
	case cliReset:
		ran, err := m.Reset(ctx)
		return report(verbRolledBack, ran, err)
	case cliRefresh:
		ran, err := m.Refresh(ctx, *steps)
		_ = report(verbMigrated, ran, err)
		if err != nil || !*seed {
			return err
		}
		return SeedReportOn(ctx, out, seedConn, names...)
	case cliFresh:
		ran, err := m.Fresh(ctx)
		_ = report(verbMigrated, ran, err)
		if err != nil || !*seed {
			return err
		}
		return SeedReportOn(ctx, out, seedConn, names...)
	case cliWipe:
		if err := wipe(ctx, m.conn(), *dropViews); err != nil {
			return err
		}
		fmt.Fprintln(out, msgWiped)
		return nil
	case cliStatus:
		st, err := m.Status(ctx)
		for _, s := range st {
			state := statePending
			if s.Ran {
				state = fmt.Sprintf(stateFmtRan, s.Batch)
			}
			fmt.Fprintf(out, reportFmtStatus, state, s.Name)
		}
		return err
	case cliDB:
		return SeedReportOn(ctx, out, seedConn, names...)
	case cliMake:
		if len(positional) != makeArgs {
			return fmt.Errorf(errFmtMakeUsage, cmd)
		}
		var (
			path string
			err  error
		)
		switch sub {
		case noSubCommand, scaffoldMigration:
			path, err = MakeMigration(*dir, *pkg, positional[firstItem], time.Now().UTC())
		case scaffoldSeeder:
			path, err = MakeSeeder(*dir, *pkg, positional[firstItem])
		case scaffoldModel:
			path, err = MakeModel(*dir, *pkg, positional[firstItem])
		}
		if err == nil {
			fmt.Fprintln(out, verbCreated, path)
		}
		return err
	}
	return fmt.Errorf(errFmtUnknownCLICommand, cmd)
}

const (
	cliMigrate  = "migrate"
	cliInstall  = "install"
	cliRollback = "rollback"
	cliReset    = "reset"
	cliRefresh  = "refresh"
	cliFresh    = "fresh"
	cliWipe     = "wipe"
	cliStatus   = "status"
	cliDB       = "db"
	cliMake     = "make"

	commandSeparator = ":"
	cliMigratePrefix = cliMigrate + commandSeparator
	noSubCommand     = ""
	subSeed          = "seed"
	makeArgs         = 1
)

const (
	scaffoldMigration = "migration"
	scaffoldSeeder    = "seeder"
	scaffoldModel     = "model"
)

const (
	flagPrefix    = "-"
	flagStep      = "step"
	flagPretend   = "pretend"
	flagSteps     = "steps"
	flagBatch     = "batch"
	flagIsolated  = "isolated"
	flagDropViews = "drop-views"
	flagSeed      = "seed"
	flagClass     = "class"
	flagDir       = "dir"
	flagPackage   = "package"
	flagDatabase  = "database"
)

const (
	usageStep      = "run each migration in its own batch"
	usagePretend   = "print the SQL instead of running it"
	usageSteps     = "number of migrations to roll back or refresh"
	usageBatch     = "roll back this batch only"
	usageIsolated  = "hold the migration lock; skip when another run holds it"
	usageDropViews = "fresh also drops views"
	usageSeed      = "run seeders after migrating"
	usageClass     = "run only this seeder"
	usageDir       = "directory for new migrations"
	usagePackage   = "package name for new migrations"
	usageDatabase  = "connection holding the migrations table"

	defaultScaffoldDir     = "migrations"
	defaultScaffoldPackage = "migrations"
)

const (
	reportFmtVerb       = "%-12s %s\n"
	reportFmtPretend    = "-- %s\n%s;\n"
	reportFmtStatus     = "%-10s %s\n"
	statementTerminator = ";\n"
	proseListSeparator  = ", "
	verbMigrated        = "Migrated"
	verbRolledBack      = "Rolled back"
	verbCreated         = "Created"
	statePending        = "Pending"
	stateFmtRan         = "Ran [%d]"
	msgNothingToDo      = "Nothing to do."
	msgLocked           = "Another migration run holds the lock; nothing to do."
	msgInstalled        = "Migration table created."
	msgWiped            = "Dropped all tables."
)

const (
	errFmtMakeUsage         = "usage: %s <name>"
	errFmtUnknownCLICommand = "unknown command %q"
	errFmtRefusedFlags      = "%s does not take %s"
	errFmtScaffoldName      = "schema: %s name %q must match %s"
	errFmtScaffoldPackage   = "schema: package %q is not a Go identifier"
	errFmtRender            = "schema: rendering %s: %w"
	errFmtCreateFile        = "schema: creating %s: %w"
	errFmtWriteFile         = "schema: writing %s: %w"
)

const (
	migrationNamePattern = `^[a-z][a-z0-9_]*$`
	seederNamePattern    = `^[A-Za-z][A-Za-z0-9_-]*$`
	modelNamePattern     = `^[A-Z][A-Za-z0-9]*$`
	createPattern        = `^create_(\w+?)_table$`
	alterPattern         = `^\w+_(?:to|from|in)_(\w+?)(?:_table)?$`
	tableSubmatch        = 1
	migrationTimeLayout  = "2006_01_02_150405"
)

const (
	anonymousTemplate = ""
	tmplPackage       = "Package"
	tmplName          = "Name"
	tmplCreate        = "Create"
	tmplTable         = "Table"
	goFileExt         = ".go"
	noPath            = ""
	scaffoldDirPerm   = 0o750
	scaffoldFilePerm  = 0o600
)

const migrationTemplate = `package {{.Package}}

import (
	"context"

	"github.com/stubbedev/storm/schema"
)

func init() {
	schema.Register(schema.Migration{
		Name: "{{.Name}}",
		Up: func(ctx context.Context, s *schema.Builder) error {
{{- if .Create}}
			return s.Create(ctx, "{{.Table}}", func(t *schema.Blueprint) {
				t.ID()
				t.Timestamps()
			})
{{- else if .Table}}
			return s.Table(ctx, "{{.Table}}", func(t *schema.Blueprint) {
			})
{{- else}}
			return nil
{{- end}}
		},
		Down: func(ctx context.Context, s *schema.Builder) error {
{{- if .Create}}
			return s.DropIfExists(ctx, "{{.Table}}")
{{- else if .Table}}
			return s.Table(ctx, "{{.Table}}", func(t *schema.Blueprint) {
			})
{{- else}}
			return nil
{{- end}}
		},
	})
}
`

// commandFlags lists the flags each command reads; any other flag, or a
// sub-command where none exists, is refused rather than ignored (a
// rollback -pretend must not roll back for real).
var commandFlags = map[string][]string{
	cliMigrate:  {flagStep, flagPretend, flagIsolated, flagSeed, flagClass, flagDatabase},
	cliInstall:  {flagDatabase},
	cliRollback: {flagSteps, flagBatch, flagDatabase},
	cliReset:    {flagDatabase},
	cliRefresh:  {flagSteps, flagSeed, flagClass, flagDatabase},
	cliFresh:    {flagSeed, flagClass, flagDropViews, flagDatabase},
	cliWipe:     {flagDropViews, flagDatabase},
	cliStatus:   {flagDatabase},
	cliDB:       {flagClass, flagDatabase},
	cliMake:     {flagDir, flagPackage},
}

var subCommands = map[string][]string{cliDB: {subSeed}, cliMake: {noSubCommand, scaffoldMigration, scaffoldSeeder, scaffoldModel}}

func checkCommand(fs *flag.FlagSet, head, sub string) error {
	allowed, known := commandFlags[head]
	if !known {
		return fmt.Errorf(errFmtUnknownCLICommand, head)
	}
	if subs := subCommands[head]; !slices.Contains(subs, sub) && (sub != noSubCommand || subs != nil) {
		return fmt.Errorf(errFmtUnknownCLICommand, head+commandSeparator+sub)
	}
	var refused []string
	fs.Visit(func(f *flag.Flag) {
		if !slices.Contains(allowed, f.Name) {
			refused = append(refused, flagPrefix+f.Name)
		}
	})
	if len(refused) > emptyLen {
		return fmt.Errorf(errFmtRefusedFlags, strings.TrimSuffix(head+commandSeparator+sub, commandSeparator), strings.Join(refused, proseListSeparator))
	}
	return nil
}

var (
	migrationNameRe = regexp.MustCompile(migrationNamePattern)
	seederNameRe    = regexp.MustCompile(seederNamePattern)
	modelNameRe     = regexp.MustCompile(modelNamePattern)
	createRe        = regexp.MustCompile(createPattern)
	alterRe         = regexp.MustCompile(alterPattern)
	makeTmpl        = template.Must(template.New(anonymousTemplate).Parse(migrationTemplate))
)

// MakeMigration writes a migration skeleton (make:migration), guessing the
// table from names like create_flights_table or add_votes_to_users_table.
func MakeMigration(dir, pkg, name string, at time.Time) (string, error) {
	name = strings.ToLower(strings.ReplaceAll(name, altNameSeparator, nameSeparator))
	if err := checkScaffold(scaffoldMigration, name, migrationNameRe, pkg); err != nil {
		return noPath, err
	}
	full := at.UTC().Format(migrationTimeLayout) + nameSeparator + name
	data := map[string]any{tmplPackage: pkg, tmplName: full}
	if m := createRe.FindStringSubmatch(name); m != nil {
		data[tmplCreate], data[tmplTable] = true, m[tableSubmatch]
	} else if m := alterRe.FindStringSubmatch(name); m != nil {
		data[tmplTable] = m[tableSubmatch]
	}
	return writeNew(dir, full+goFileExt, makeTmpl, data)
}

// checkScaffold refuses a name or package that would escape the target
// directory or not compile once written into a Go source file.
func checkScaffold(kind, name string, valid *regexp.Regexp, pkg string) error {
	if !valid.MatchString(name) {
		return fmt.Errorf(errFmtScaffoldName, kind, name, valid)
	}
	if !token.IsIdentifier(pkg) {
		return fmt.Errorf(errFmtScaffoldPackage, pkg)
	}
	return nil
}

// writeNew renders t into dir/file, refusing to overwrite an existing
// file. The source is rendered before the file is created, and a failed
// write removes the file, so no half-written source is left behind.
func writeNew(dir, file string, t *template.Template, data any) (string, error) {
	var src bytes.Buffer
	if err := t.Execute(&src, data); err != nil {
		return noPath, fmt.Errorf(errFmtRender, file, err)
	}
	if err := os.MkdirAll(dir, scaffoldDirPerm); err != nil {
		return noPath, fmt.Errorf(errFmtCreateFile, dir, err)
	}
	path := filepath.Join(dir, file)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, scaffoldFilePerm) //nolint:gosec // the path is assembled from the -dir flag and a generated file name
	if err != nil {
		return noPath, fmt.Errorf(errFmtCreateFile, path, err)
	}
	_, err = f.Write(src.Bytes())
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return noPath, errors.Join(fmt.Errorf(errFmtWriteFile, path, err), os.Remove(path))
	}
	return path, nil
}
