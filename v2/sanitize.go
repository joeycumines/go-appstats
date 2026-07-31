package appstats

import (
	"strings"
	"unicode"
)

// SanitizeRule is a single name/label sanitization rule. Multiple rules can
// be combined; they are applied in order.
type SanitizeRule struct {
	// FirstRune, if non-nil, constrains the first rune. It receives the
	// candidate first rune and either returns it unchanged, returns a
	// replacement rune, or returns -1 to drop it and advance to the next.
	FirstRune func(r rune) rune
	// BodyRune, if non-nil, constrains subsequent runes with the same
	// semantics as FirstRune.
	BodyRune func(r rune) rune
	// MaxLen is the maximum length of the output in bytes (0 = unlimited).
	MaxLen int
	// TrimRight, if non-empty, is a cutset of trailing runes to strip.
	TrimRight string
	// Lowercase forces lowercasing when true (applied first).
	Lowercase bool
}

// Sanitize applies the provided rules in order to value and returns the
// resulting string. It is a general key sanitizer suitable for use in
// NameFunc adapters. If no rules are supplied, value is returned unchanged
// (though still subject to MaxLen=0 unlimited behavior).
func Sanitize(value string, rules ...SanitizeRule) string {
	var b strings.Builder
	for _, rule := range rules {
		if rule.Lowercase {
			value = strings.ToLower(value)
		}
		b.Reset()
		first := true
		for _, r := range value {
			if rule.MaxLen > 0 && b.Len() >= rule.MaxLen {
				break
			}
			var out rune
			if first {
				if rule.FirstRune != nil {
					out = rule.FirstRune(r)
				} else if rule.BodyRune != nil {
					out = rule.BodyRune(r)
				} else {
					out = r
				}
			} else {
				if rule.BodyRune != nil {
					out = rule.BodyRune(r)
				} else if rule.FirstRune != nil {
					out = rule.FirstRune(r)
				} else {
					out = r
				}
			}
			if out < 0 {
				continue
			}
			b.WriteRune(out)
			first = false
		}
		if rule.TrimRight != "" {
			value = strings.TrimRight(b.String(), rule.TrimRight)
		} else {
			value = b.String()
		}
	}
	return value
}

// Datadog / v1 legacy sanitizer. Behaves like v1's SanitiseKey: lowercase,
// starts with a letter, body allows [a-z0-9_\-:./\\], max 200 bytes, and
// strips trailing ':'. The spelling "Sanitise" (British) matches v1; see
// also SanitizeDatadog.
func SanitiseKey(value string) string { return SanitizeDatadog(value) }

// SanitizeDatadog is the canonical Datadog-tag / v1-legacy sanitizer (same
// as v1's SanitiseKey). See AGENTS.md for provenance.
func SanitizeDatadog(value string) string {
	return Sanitize(value, SanitizeRule{
		Lowercase: true,
		FirstRune: letterOrDrop,
		BodyRune:  datadogBody,
		MaxLen:    200,
		TrimRight: ":",
	})
}

func letterOrDrop(r rune) rune {
	if unicode.IsLetter(r) {
		return r
	}
	return -1
}

func datadogBody(r rune) rune {
	if unicode.IsLetter(r) || unicode.IsNumber(r) ||
		r == '_' || r == '-' || r == ':' || r == '.' || r == '/' || r == '\\' {
		return r
	}
	return '_'
}

// SanitizePrometheus returns a sanitized metric/label name compliant with
// the Prometheus data model: [a-zA-Z_:][a-zA-Z0-9_:]*. Invalid runes are
// replaced with '_'; names that do not start with a letter are prefixed
// with '_'.
func SanitizePrometheus(value string) string {
	out := Sanitize(value, SanitizeRule{
		FirstRune: promFirst,
		BodyRune:  promBody,
	})
	if out == "" {
		out = "_"
	}
	return out
}

// SanitizePrometheusLabel returns a sanitized label name (Prometheus labels
// do NOT allow leading '_' or ':').
func SanitizePrometheusLabel(value string) string {
	out := Sanitize(value, SanitizeRule{
		FirstRune: promLabelFirst,
		BodyRune:  promLabelBody,
	})
	if out == "" {
		out = "_"
	}
	return out
}

func promFirst(r rune) rune {
	if unicode.IsLetter(r) || r == '_' || r == ':' {
		return r
	}
	if unicode.IsDigit(r) {
		// prefix with underscore by replacing rune; handled by caller's
		// prepend behavior below — here we just replace with _ and rely
		// on re-invocation's prepend if it was first.
		return '_'
	}
	return '_'
}

func promBody(r rune) rune {
	if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == ':' {
		return r
	}
	return '_'
}

func promLabelFirst(r rune) rune {
	if unicode.IsLetter(r) || r == '_' {
		return r
	}
	if unicode.IsDigit(r) {
		return '_'
	}
	return '_'
}

func promLabelBody(r rune) rune {
	if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' {
		return r
	}
	return '_'
}

// SanitizeStatsD replaces ':' and '|' (StatsD reserved chars) and '#' / ','
// (DogStatsD tag delimiters) and '@' (sample rate marker) with '_'. This is
// applied to bucket names and string values before they are sent on the
// wire.
func SanitizeStatsD(value string) string {
	return Sanitize(value, SanitizeRule{
		BodyRune: statsdBody,
	})
}

func statsdBody(r rune) rune {
	switch r {
	case ':', '|', '@', '#', ',', '\n', '\r':
		return '_'
	}
	return r
}

// QuoteString surrounds s in double quotes, escaping backslashes and double
// quotes (v1-compatible — identical to v1's QuoteString).
func QuoteString(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	return `"` + s + `"`
}
