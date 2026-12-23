package main

import (
	"context"

	"github.com/stubbedev/storm/example/migrations"
	"github.com/stubbedev/storm/orm"
	"github.com/stubbedev/storm/schema"
)

const (
	countriesSeeder = "Countries"
	denmarkID       = 1
	denmark         = "Denmark"
	norwayID        = 2
	norway          = "Norway"
)

func init() {
	schema.RegisterSeeder(schema.Seeder{
		Name: countriesSeeder,
		Run: func(ctx context.Context) error {
			return orm.From(migrations.CountriesTable).WithContext(ctx).Upsert([]map[string]any{
				{orm.DefaultKey: denmarkID, migrations.CountriesName: denmark},
				{orm.DefaultKey: norwayID, migrations.CountriesName: norway},
			}, []string{orm.DefaultKey})
		},
	})
}
