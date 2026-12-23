package orm

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/stubbedev/storm/internal/sqltext"
)

const (
	firstByte = 0
	byteLen   = 1
	noEnd     = 0
	topLevel  = 0
	notFound  = -1
)

const (
	escapeStringUpper = 'E'
	escapeStringLower = 'e'
	maxWhitespace     = ' '
	firstLower        = 'a'
	lastLower         = 'z'
	firstUpper        = 'A'
	lastUpper         = 'Z'
	firstDigit        = '0'
	lastDigit         = '9'
	endOfInput        = ""
	shebangMark       = "!"
)

const (
	bracketedIdentifier = "bracketed identifier"
	dollarQuotedString  = "dollar-quoted string"
	blockComment        = "comment"
	errFmtQuote         = "%c quote"
	errFmtUnterminated  = "unterminated %s at byte %d"
)

type lexicon struct {
	backslashQuotes       string
	eStrings              bool
	dollarQuotes          bool
	bracketIdents         bool
	nestedComments        bool
	executableComments    bool
	dashCommentNeedsSpace bool
	hashComments          hashCommentRule
}

type hashCommentRule int

const (
	noHashComment hashCommentRule = iota
	hashAnywhere
	hashBeforeSpaceOrBang
)

type lexer interface{ lexicon() lexicon }

func lexiconOf(d Dialect) lexicon {
	if l, ok := d.(lexer); ok {
		return l.lexicon()
	}
	return lexicon{}
}

func (l lexicon) backslashEscapes(quote byte) bool {
	return strings.IndexByte(l.backslashQuotes, quote) != notFound
}

func (l lexicon) textEnd(s string, i int) (int, error) {
	rest := s[i:]
	switch c := rest[firstByte]; {
	case c == sqltext.SingleQuote || c == sqltext.DoubleQuote || c == sqltext.Backtick:
		return quotedEnd(s, i, l.backslashEscapes(c))
	case l.bracketIdents && c == sqltext.OpenBracket:
		return closedBy(s, i, string(sqltext.CloseBracket), bracketedIdentifier)
	case l.eStrings && (c == escapeStringUpper || c == escapeStringLower) && strings.HasPrefix(rest[byteLen:], string(sqltext.SingleQuote)) && !identAt(s, i-byteLen):
		return quotedEnd(s, i+byteLen, true)
	case strings.HasPrefix(rest, sqltext.LineComment) && l.dashComment(rest[len(sqltext.LineComment):]),
		c == sqltext.Hash && l.hashComment(rest[byteLen:]):
		return lineEnd(s, i), nil
	case strings.HasPrefix(rest, sqltext.BlockCommentOpen) && !l.executable(rest):
		return l.commentEnd(s, i)
	case l.dollarQuotes && c == sqltext.Dollar && !identAt(s, i-byteLen):
		return dollarEnd(s, i)
	}
	return i, nil
}

func (l lexicon) dashComment(after string) bool {
	return !l.dashCommentNeedsSpace || after == endOfInput || after[firstByte] <= maxWhitespace
}

func (l lexicon) hashComment(after string) bool {
	switch l.hashComments {
	case hashAnywhere:
		return true
	case hashBeforeSpaceOrBang:
		return strings.HasPrefix(after, sqltext.Space) || strings.HasPrefix(after, shebangMark)
	}
	return false
}

func (l lexicon) executable(comment string) bool {
	return l.executableComments && (strings.HasPrefix(comment, sqltext.MySQLExecutable) || strings.HasPrefix(comment, sqltext.MariaDBExecutable))
}

func (l lexicon) commentEnd(s string, i int) (int, error) {
	depth := topLevel
	for j := i; j+byteLen < len(s); j++ {
		switch {
		case strings.HasPrefix(s[j:], sqltext.BlockCommentOpen) && (depth == topLevel || l.nestedComments):
			depth++
			j++
		case strings.HasPrefix(s[j:], sqltext.BlockCommentClose):
			depth--
			j++
			if depth == topLevel {
				return j + byteLen, nil
			}
		}
	}
	return noEnd, unterminated(blockComment, i)
}

func quotedEnd(s string, open int, backslash bool) (int, error) {
	q := s[open]
	for j := open + byteLen; j < len(s); j++ {
		switch {
		case backslash && s[j] == sqltext.Backslash:
			j++
		case s[j] != q:
		case j+byteLen < len(s) && s[j+byteLen] == q:
			j++
		default:
			return j + byteLen, nil
		}
	}
	return noEnd, unterminated(fmt.Sprintf(errFmtQuote, q), open)
}

func closedBy(s string, i int, closer, what string) (int, error) {
	end := strings.Index(s[i+byteLen:], closer)
	if end == notFound {
		return noEnd, unterminated(what, i)
	}
	return i + byteLen + end + len(closer), nil
}

func lineEnd(s string, i int) int {
	if end := strings.IndexByte(s[i:], sqltext.Newline); end != notFound {
		return i + end
	}
	return len(s)
}

func dollarEnd(s string, i int) (int, error) {
	n := i + byteLen
	for n < len(s) && (isTagStart(s[n]) || n > i+byteLen && isDigit(s[n])) {
		n++
	}
	if n == len(s) || s[n] != sqltext.Dollar {
		return i, nil
	}
	return closedBy(s, i, s[i:n+byteLen], dollarQuotedString)
}

func identAt(s string, i int) bool {
	return i >= firstByte && (isTagStart(s[i]) || isDigit(s[i]) || s[i] == sqltext.Dollar)
}

func isTagStart(c byte) bool {
	return c >= firstLower && c <= lastLower || c >= firstUpper && c <= lastUpper || c == sqltext.Underscore || c >= utf8.RuneSelf
}

func isDigit(c byte) bool { return c >= firstDigit && c <= lastDigit }

func unterminated(what string, at int) error {
	return fmt.Errorf(errFmtUnterminated, what, at)
}
