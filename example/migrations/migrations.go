// Package migrations holds the example schema. Each migration registers
// itself; `go run ./example/migrate make <name>` scaffolds new ones here.
//
// The schema targets the transactional engines (SQLite, Postgres, MySQL,
// MariaDB) the example models run on, and is not meant for the analytical
// ones, which refuse it with a *schema.UnsupportedError: DuckDB enforces
// only NO ACTION and RESTRICT foreign keys, so users' NullOnDelete and
// role_user's CascadeOnDelete cannot be expressed; ClickHouse generates no
// integer keys (every ID() here), and has no foreign keys or unique
// indexes. The models' auto-increment keys need generated keys too.
package migrations

import (
	"context"

	"github.com/stubbedev/storm/internal/engine"
	"github.com/stubbedev/storm/orm"
	"github.com/stubbedev/storm/schema"
)

const AuditConnection = "audit"

const (
	createCountries       = "2026_01_01_000000_create_countries_table"
	createUsers           = "2026_01_01_000001_create_users_table"
	createPosts           = "2026_01_01_000002_create_posts_table"
	createVideos          = "2026_01_01_000003_create_videos_table"
	createComments        = "2026_01_01_000004_create_comments_table"
	createRoles           = "2026_01_01_000005_create_roles_table"
	createRoleUser        = "2026_01_01_000006_create_role_user_table"
	createTags            = "2026_01_01_000007_create_tags_table"
	createTaggables       = "2026_01_01_000008_create_taggables_table"
	createImages          = "2026_01_01_000009_create_images_table"
	createAuditLog        = "2026_01_01_000010_create_audit_log_table"
	addPostsTitleFullText = "2026_01_01_000011_add_title_fulltext_to_posts_table"
)

const (
	CountriesTable = "countries"
	CountriesName  = "name"
)

const (
	usersTable     = "users"
	usersCountryID = "country_id"
	usersName      = "name"
	usersEmail     = "email"
	usersActive    = "active"
	usersKarma     = "karma"
	usersSettings  = "settings"
	noKarma        = 0
)

const (
	postsTable     = "posts"
	postsUserID    = "user_id"
	postsTitle     = "title"
	postsPublished = "published"
	postsViews     = "views"
	noViews        = 0
)

const (
	videosTable = "videos"
	videosTitle = "title"
)

const (
	commentsTable         = "comments"
	commentsCommentable   = "commentable"
	commentsBody          = "body"
	commentsTimePrecision = 6
)

const (
	rolesTable = "roles"
	rolesName  = "name"
)

const (
	roleUserTable     = "role_user"
	roleUserUserID    = "user_id"
	roleUserRoleID    = "role_id"
	roleUserGrantedBy = "granted_by"
	noGrantor         = ""
)

const (
	tagsTable = "tags"
	tagsName  = "name"
)

const (
	taggablesTable    = "taggables"
	taggablesTagID    = "tag_id"
	taggablesTaggable = "taggable"
)

const (
	imagesTable     = "images"
	imagesImageable = "imageable"
	imagesURL       = "url"
)

const (
	auditLogTable  = "audit_log"
	auditLogAction = "action"
)

type B = schema.Blueprint

func create(name, table string, fn func(*B)) schema.Migration {
	return schema.Migration{
		Name: name,
		Up:   func(ctx context.Context, s *schema.Builder) error { return s.Create(ctx, table, fn) },
		Down: func(ctx context.Context, s *schema.Builder) error { return s.DropIfExists(ctx, table) },
	}
}

func init() {
	schema.Register(
		create(createCountries, CountriesTable, func(t *B) {
			t.ID()
			t.String(CountriesName)
		}),
		create(createUsers, usersTable, func(t *B) {
			t.ID()
			t.ForeignID(usersCountryID).Nullable().Constrained(CountriesTable).NullOnDelete()
			t.String(usersName)
			t.String(usersEmail).Unique()
			t.Boolean(usersActive).Default(true)
			t.Integer(usersKarma).Default(noKarma)
			t.JSONB(usersSettings).Nullable()
			t.Timestamps()
			t.SoftDeletes()
			t.Index(usersCountryID, orm.DefaultKey)
		}),
		create(createPosts, postsTable, func(t *B) {
			t.ID()
			t.UnsignedBigInteger(postsUserID).Index()
			t.String(postsTitle)
			t.Boolean(postsPublished).Default(false)
			t.BigInteger(postsViews).Default(noViews)
			t.Timestamps()
		}),
		schema.Migration{
			Name: addPostsTitleFullText,
			Up: func(ctx context.Context, s *schema.Builder) error {
				if driver, err := s.DriverName(ctx); err != nil || driver == engine.SQLite {
					return err // SQLite has no full text indexes; whereFullText falls back to LIKE
				}
				return s.Table(ctx, postsTable, func(t *B) { t.FullText(postsTitle) })
			},
			Down: func(ctx context.Context, s *schema.Builder) error {
				if driver, err := s.DriverName(ctx); err != nil || driver == engine.SQLite {
					return err
				}
				return s.Table(ctx, postsTable, func(t *B) { t.DropFullTextOn(postsTitle) })
			},
		},
		create(createVideos, videosTable, func(t *B) {
			t.ID()
			t.String(videosTitle)
		}),
		create(createComments, commentsTable, func(t *B) {
			t.ID()
			t.Morphs(commentsCommentable)
			t.Text(commentsBody)
			t.Timestamps(commentsTimePrecision)
		}),
		create(createRoles, rolesTable, func(t *B) {
			t.ID()
			t.String(rolesName).Unique()
		}),
		create(createRoleUser, roleUserTable, func(t *B) {
			t.ForeignID(roleUserUserID).Constrained().CascadeOnDelete()
			t.ForeignID(roleUserRoleID).Constrained().CascadeOnDelete()
			t.String(roleUserGrantedBy).Default(noGrantor)
			t.Timestamps()
			t.Primary(roleUserUserID, roleUserRoleID)
		}),
		create(createTags, tagsTable, func(t *B) {
			t.ID()
			t.String(tagsName).Unique()
		}),
		create(createTaggables, taggablesTable, func(t *B) {
			t.ForeignID(taggablesTagID).Constrained().CascadeOnDelete()
			t.Morphs(taggablesTaggable)
		}),
		create(createImages, imagesTable, func(t *B) {
			t.ID()
			t.Morphs(imagesImageable)
			t.String(imagesURL)
		}),
		schema.Migration{
			Name:       createAuditLog,
			Connection: AuditConnection,
			Up: func(ctx context.Context, s *schema.Builder) error {
				return s.Create(ctx, auditLogTable, func(t *B) {
					t.UUIDPrimary()
					t.String(auditLogAction)
				})
			},
			Down: func(ctx context.Context, s *schema.Builder) error { return s.DropIfExists(ctx, auditLogTable) },
		},
	)
}
