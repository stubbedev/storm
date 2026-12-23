package orm

import (
	"strings"
	"testing"
)

func TestRawBindsOnlyPlaceholdersOutsideText(t *testing.T) {
	cases := []struct {
		dialect Dialect
		sql     string
		want    string
	}{
		{SQLite, "SELECT 'what?', \"a?\", `b?`, ?", "SELECT 'what?', \"a?\", `b?`, ?"},
		{SQLite, "SELECT 'it''s ?', ?", "SELECT 'it''s ?', ?"},
		{SQLite, "SELECT [col?] FROM t WHERE x = ?", "SELECT [col?] FROM t WHERE x = ?"},
		{SQLite, "SELECT ? -- what?\n", "SELECT ? -- what?\n"},
		{SQLite, "SELECT ? -- what?", "SELECT ? -- what?"},
		{SQLite, "SELECT /* what? */ ?", "SELECT /* what? */ ?"},
		{SQLite, "SELECT ?? = ?", "SELECT ? = ?"},
		{Postgres, `SELECT E'it\'s ?', $1, ?`, `SELECT E'it\'s ?', $1, $1`},
		{Postgres, `SELECT name'x', ?`, `SELECT name'x', $1`},
		{Postgres, "SELECT $$a ? b$$, $tag$c ? $ d$tag$, ?", "SELECT $$a ? b$$, $tag$c ? $ d$tag$, $1"},
		{Postgres, "SELECT price$ FROM t WHERE x = ? AND y$z = 1", "SELECT price$ FROM t WHERE x = $1 AND y$z = 1"},
		{Postgres, "SELECT /* a /* b ? */ c ? */ ?", "SELECT /* a /* b ? */ c ? */ $1"},
		{Postgres, "SELECT data ?? 'key' AND id = ?", "SELECT data ? 'key' AND id = $1"},
		{Postgres, `SELECT '\', ?`, `SELECT '\', $1`},
		{DuckDB, "SELECT $$a?$$, ?", "SELECT $$a?$$, ?"},
		{MySQL, `SELECT 'it\'s ?', "q\"?", ?`, `SELECT 'it\'s ?', "q\"?", ?`},
		{MySQL, "SELECT `a\\`, ?", "SELECT `a\\`, ?"},
		{MySQL, "SELECT ? # what?\n", "SELECT ? # what?\n"},
		{MySQL, "SELECT 1--?", "SELECT 1--?"},
		{MySQL, "SELECT ? -- what?", "SELECT ? -- what?"},
		{MySQL, "SELECT 1 /*! + ? */", "SELECT 1 /*! + ? */"},
		{MySQL, "SELECT /* a /* b */ ?", "SELECT /* a /* b */ ?"},
		{MariaDB, "SELECT 1 /*M! + ? */", "SELECT 1 /*M! + ? */"},
		{MariaDB, `SELECT 'it\'s ?', ?`, `SELECT 'it\'s ?', ?`},
		{ClickHouse, "SELECT 'it\\'s ?', `we\\`ird?`, ?", "SELECT 'it\\'s ?', `we\\`ird?`, ?"},
		{ClickHouse, "SELECT $h$x?$h$, ?", "SELECT $h$x?$h$, ?"},
		{ClickHouse, "SELECT ? # what?\n", "SELECT ? # what?\n"},
		{ClickHouse, "SELECT ? #! what?\n", "SELECT ? #! what?\n"},
		{ClickHouse, "SELECT /* a /* ? */ b ? */ ?", "SELECT /* a /* ? */ b ? */ ?"},
	}
	for _, c := range cases {
		b := &SQL{Dialect: c.dialect}
		b.Raw(c.sql, 7)
		if b.err != nil {
			t.Errorf("%s Raw(%q): %v", c.dialect.Name(), c.sql, b.err)
			continue
		}
		if got := b.String(); got != c.want || len(b.args) != 1 {
			t.Errorf("%s Raw(%q) = %q with %d args, want %q with 1", c.dialect.Name(), c.sql, got, len(b.args), c.want)
		}
	}
}

func TestRawRefusesUnterminatedText(t *testing.T) {
	cases := []struct {
		dialect Dialect
		sql     string
		what    string
	}{
		{SQLite, "SELECT 'open ?", "' quote at byte 7"},
		{SQLite, `SELECT "open`, `" quote at byte 7`},
		{SQLite, "SELECT [open", "bracketed identifier at byte 7"},
		{SQLite, "SELECT /* open */ /* ?", "comment at byte 18"},
		{SQLite, "SELECT /*/ ?", "comment at byte 7"},
		{Postgres, "SELECT /* a /* b */ ?", "comment at byte 7"},
		{Postgres, "SELECT $t$ ? $T$", "dollar-quoted string at byte 7"},
		{Postgres, `SELECT E'\'`, "' quote at byte 8"},
		{MySQL, `SELECT 'a\'`, "' quote at byte 7"},
		{ClickHouse, "SELECT `a\\`", "` quote at byte 7"},
	}
	for _, c := range cases {
		b := &SQL{Dialect: c.dialect}
		b.Raw(c.sql)
		if b.err == nil || !strings.Contains(b.err.Error(), "unterminated "+c.what) {
			t.Errorf("%s Raw(%q) error = %v, want unterminated %s", c.dialect.Name(), c.sql, b.err, c.what)
		}
	}
}
