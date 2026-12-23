package orm

import (
	"fmt"
	"strings"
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
	return strings.IndexByte(l.backslashQuotes, quote) >= 0
}

func (l lexicon) textEnd(s string, i int) (int, error) {
	rest := s[i:]
	switch c := rest[0]; {
	case c == '\'' || c == '"' || c == '`':
		return quotedEnd(s, i, l.backslashEscapes(c))
	case l.bracketIdents && c == '[':
		return closedBy(s, i, "]", "bracketed identifier")
	case l.eStrings && (c == 'E' || c == 'e') && strings.HasPrefix(rest[1:], "'") && !identAt(s, i-1):
		return quotedEnd(s, i+1, true)
	case strings.HasPrefix(rest, "--") && l.dashComment(rest[2:]),
		c == '#' && l.hashComment(rest[1:]):
		return lineEnd(s, i), nil
	case strings.HasPrefix(rest, "/*") && !l.executable(rest):
		return l.commentEnd(s, i)
	case l.dollarQuotes && c == '$' && !identAt(s, i-1):
		return dollarEnd(s, i)
	}
	return i, nil
}

func (l lexicon) dashComment(after string) bool {
	return !l.dashCommentNeedsSpace || after == "" || after[0] <= ' '
}

func (l lexicon) hashComment(after string) bool {
	switch l.hashComments {
	case hashAnywhere:
		return true
	case hashBeforeSpaceOrBang:
		return strings.HasPrefix(after, " ") || strings.HasPrefix(after, "!")
	}
	return false
}

func (l lexicon) executable(comment string) bool {
	return l.executableComments && (strings.HasPrefix(comment, "/*!") || strings.HasPrefix(comment, "/*M!"))
}

func (l lexicon) commentEnd(s string, i int) (int, error) {
	depth := 0
	for j := i; j+1 < len(s); j++ {
		switch {
		case s[j] == '/' && s[j+1] == '*' && (depth == 0 || l.nestedComments):
			depth++
			j++
		case s[j] == '*' && s[j+1] == '/':
			depth--
			j++
			if depth == 0 {
				return j + 1, nil
			}
		}
	}
	return 0, unterminated("comment", i)
}

func quotedEnd(s string, open int, backslash bool) (int, error) {
	q := s[open]
	for j := open + 1; j < len(s); j++ {
		switch {
		case backslash && s[j] == '\\':
			j++
		case s[j] != q:
		case j+1 < len(s) && s[j+1] == q:
			j++
		default:
			return j + 1, nil
		}
	}
	return 0, unterminated(fmt.Sprintf("%c quote", q), open)
}

func closedBy(s string, i int, closer, what string) (int, error) {
	end := strings.Index(s[i+1:], closer)
	if end < 0 {
		return 0, unterminated(what, i)
	}
	return i + 1 + end + len(closer), nil
}

func lineEnd(s string, i int) int {
	if end := strings.IndexByte(s[i:], '\n'); end >= 0 {
		return i + end
	}
	return len(s)
}

func dollarEnd(s string, i int) (int, error) {
	n := i + 1
	for n < len(s) && (isTagStart(s[n]) || n > i+1 && isDigit(s[n])) {
		n++
	}
	if n == len(s) || s[n] != '$' {
		return i, nil
	}
	return closedBy(s, i, s[i:n+1], "dollar-quoted string")
}

func identAt(s string, i int) bool {
	return i >= 0 && (isTagStart(s[i]) || isDigit(s[i]) || s[i] == '$')
}

func isTagStart(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' || c >= 0x80
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

func unterminated(what string, at int) error {
	return fmt.Errorf("unterminated %s at byte %d", what, at)
}
