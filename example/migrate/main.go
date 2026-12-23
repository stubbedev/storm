// Command migrate is the example project's artisan-style migration CLI:
//
//	go run ./example/migrate                 # migrate
//	go run ./example/migrate status
//	go run ./example/migrate rollback -steps 1
//	go run ./example/migrate fresh -seed
//	go run ./example/migrate make create_flights_table -dir example/migrations
//	go run ./example/migrate make:seeder Users -dir example/migrations
//	go run ./example/migrate db:seed
//
// It uses SQLite files by default; set DB_DRIVER, DB_DSN and DB_AUDIT_DSN
// to target Postgres ("pgx") or MySQL ("mysql").
package main

import (
	"cmp"
	"context"
	"fmt"
	"log"
	"os"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"

	"github.com/stubbedev/storm/example/migrations"
	"github.com/stubbedev/storm/orm"
	"github.com/stubbedev/storm/schema"
)

const (
	envDriver       = "DB_DRIVER"
	envDSN          = "DB_DSN"
	envAuditDSN     = "DB_AUDIT_DSN"
	sqliteDriver    = "sqlite"
	defaultDSN      = "file:example.db?_time_format=sqlite"
	defaultAuditDSN = "file:example_audit.db?_time_format=sqlite"
	firstArg        = 1
	unset           = ""
	noDSN           = ""
	errFmtNoDSN     = "migrate: " + envDriver + " is %q, so %s must be set"
)

func main() {
	driver := cmp.Or(os.Getenv(envDriver), sqliteDriver)
	for _, c := range []struct{ name, env, sqlite string }{
		{orm.DefaultConnection, envDSN, defaultDSN},
		{migrations.AuditConnection, envAuditDSN, defaultAuditDSN},
	} {
		dsn, err := dataSource(driver, c.env, c.sqlite)
		if err != nil {
			log.Fatal(err)
		}
		if _, err := orm.Open(c.name, driver, dsn); err != nil {
			log.Fatal(err)
		}
	}
	if err := schema.Run(context.Background(), schema.NewMigrator(), os.Args[firstArg:], os.Stdout); err != nil {
		log.Fatal(err)
	}
}

// dataSource reads a DSN from env; only SQLite has a default, since a
// SQLite file name means nothing to another driver.
func dataSource(driver, env, sqlite string) (string, error) {
	switch {
	case os.Getenv(env) != unset:
		return os.Getenv(env), nil
	case driver == sqliteDriver:
		return sqlite, nil
	}
	return noDSN, fmt.Errorf(errFmtNoDSN, driver, env)
}
