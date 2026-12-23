package schema

import (
	"slices"
	"strings"
)

const (
	uncountableNouns = "audio data equipment feedback information metadata money news rice series sheep species fish deer"
	irregularNouns   = "person:people child:children man:men woman:women mouse:mice goose:geese tooth:teeth foot:feet ox:oxen " +
		"alias:aliases cache:caches movie:movies cookie:cookies zombie:zombies pie:pies tie:ties quiz:quizzes"
	latinUsNouns           = "status bus bonus campus virus census prospectus syllabus apparatus nexus"
	irregularPairSeparator = ":"
)

const (
	pluralS          = "s"
	pluralEs         = "es"
	pluralIes        = "ies"
	singularY        = "y"
	latinUsPlural    = "uses"
	sibilantEndings  = "s x z ch sh"
	esPluralEndings  = "sses xes zzes ches shes"
	singularSEndings = "ss us is"
	vowels           = "aeiou"
	oneLetter        = 1
)

var (
	uncountable       = nounSet(uncountableNouns)
	irregularPlural   = nounPairs(irregularNouns)
	irregularSingular = invert(irregularPlural)
	// latinUs lists -us nouns whose plural is -uses; other -uses words
	// (houses, causes) are an -use noun plus s.
	latinUs = nounSet(latinUsNouns)
)

var (
	sibilantSuffixes  = strings.Fields(sibilantEndings)
	esPluralSuffixes  = strings.Fields(esPluralEndings)
	singularSSuffixes = strings.Fields(singularSEndings)
)

func nounSet(nouns string) map[string]bool {
	words := strings.Fields(nouns)
	out := make(map[string]bool, len(words))
	for _, w := range words {
		out[w] = true
	}
	return out
}

func nounPairs(pairs string) map[string]string {
	fields := strings.Fields(pairs)
	out := make(map[string]string, len(fields))
	for _, f := range fields {
		one, many, _ := strings.Cut(f, irregularPairSeparator)
		out[one] = many
	}
	return out
}

func invert(m map[string]string) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[v] = k
	}
	return out
}

func hasAnySuffix(w string, suffixes []string) bool {
	return slices.ContainsFunc(suffixes, func(s string) bool { return strings.HasSuffix(w, s) })
}

// lastWord splits a snake_case name into its prefix (with the trailing
// underscore) and its last word, which inflection applies to.
func lastWord(s string) (prefix, word string) {
	i := strings.LastIndex(s, nameSeparator) + len(nameSeparator)
	return s[:i], s[i:]
}

// pluralize forms the plural of a snake_case noun, for table names
// (Laravel's Str::plural): users, categories, statuses, people.
func pluralize(s string) string {
	prefix, w := lastWord(s)
	switch {
	case w == noName || uncountable[w]:
		return s
	case irregularPlural[w] != noName:
		return prefix + irregularPlural[w]
	case strings.HasSuffix(w, singularY) && len(w) > len(singularY) && !isVowel(w[len(w)-len(singularY)-oneLetter]):
		return prefix + w[:len(w)-len(singularY)] + pluralIes
	case hasAnySuffix(w, sibilantSuffixes):
		return prefix + w + pluralEs
	}
	return prefix + w + pluralS
}

// singular is the inverse of pluralize: categories -> category,
// statuses -> status, houses -> house, people -> person.
func singular(s string) string {
	prefix, w := lastWord(s)
	switch {
	case w == noName || uncountable[w]:
		return s
	case irregularSingular[w] != noName:
		return prefix + irregularSingular[w]
	case strings.HasSuffix(w, pluralIes) && len(w) > len(pluralIes) && !isVowel(w[len(w)-len(pluralIes)-oneLetter]):
		return prefix + w[:len(w)-len(pluralIes)] + singularY
	case strings.HasSuffix(w, latinUsPlural):
		if stem := w[:len(w)-len(pluralEs)]; latinUs[stem] {
			return prefix + stem
		}
		return prefix + w[:len(w)-len(pluralS)]
	case hasAnySuffix(w, esPluralSuffixes):
		return prefix + w[:len(w)-len(pluralEs)]
	case hasAnySuffix(w, singularSSuffixes):
		return s
	case strings.HasSuffix(w, pluralS):
		return prefix + w[:len(w)-len(pluralS)]
	}
	return s
}

func isVowel(c byte) bool { return strings.IndexByte(vowels, c) != notFound }
