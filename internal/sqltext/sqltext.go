package sqltext

const (
	SingleQuote  = '\''
	DoubleQuote  = '"'
	Backtick     = '`'
	Backslash    = '\\'
	OpenBracket  = '['
	CloseBracket = ']'
	Placeholder  = '?'
	Dollar       = '$'
	Hash         = '#'
	Newline      = '\n'
	Underscore   = '_'
)

const (
	EscapedSingleQuote = "''"
	EscapedDoubleQuote = `""`
	EscapedBackslash   = `\\`
	Space              = " "
	ListSeparator      = ", "
	OpenParen          = "("
	CloseParen         = ")"
	QualifierSeparator = "."
	LineComment        = "--"
	BlockCommentOpen   = "/*"
	BlockCommentClose  = "*/"
	MySQLExecutable    = "/*!"
	MariaDBExecutable  = "/*M!"
)

const (
	As                  = " AS "
	From                = " FROM "
	Where               = " WHERE "
	On                  = " ON "
	OrderBy             = " ORDER BY "
	In                  = " IN ("
	Equals              = " = "
	Concat              = " || "
	AlterTable          = "ALTER TABLE "
	InsertInto          = "INSERT INTO "
	Savepoint           = "SAVEPOINT "
	RollbackToSavepoint = "ROLLBACK TO SAVEPOINT "
	ReleaseSavepoint    = "RELEASE SAVEPOINT "
	Null                = "NULL"
	CurrentTimestamp    = "CURRENT_TIMESTAMP"
	ResetSQLiteSequence = "DELETE FROM sqlite_sequence WHERE name = "
	TimestampLayout     = "2006-01-02 15:04:05.999999999"
)
