package appstats

import (
	"fmt"
	"math/big"
	"strings"
	"time"
	"unicode"
)

// normalizeToDuration is the v2 replacement for v1's TimingToDuration. It
// accepts:
//
//   - time.Duration → returned as-is
//   - time.Time → time.Since(v) (injected clock via timeNow for tests)
//   - numeric types (int/int32/int64/float32/float64/uint/...) → value*multi
//   - string → either time.ParseDuration, or a big.Rat-compatible numeric
//     string (commas and whitespace stripped) multiplied by multi.
//
// It returns (0, false) if v cannot be converted, or multi ≤ 0.
func normalizeToDuration(v any, multi time.Duration) (time.Duration, bool) {
	if multi <= 0 {
		return 0, false
	}
	switch x := v.(type) {
	case time.Duration:
		return x, true
	case time.Time:
		return timeNow().Sub(x), true
	}

	s := toString(v)
	if r, ok := stringToRat(s); ok {
		r.Mul(r, new(big.Rat).SetInt64(int64(multi)))
		i, _ := new(big.Float).SetRat(r).Int64()
		return time.Duration(i), true
	}
	if d, err := time.ParseDuration(s); err == nil {
		return d, true
	}
	return 0, false
}

// stringToRat strips commas/whitespace and parses the string as a big.Rat.
// It is a direct port of v1's stringToRat (same behavior).
func stringToRat(s string) (*big.Rat, bool) {
	return new(big.Rat).SetString(strings.Map(
		func(r rune) rune {
			if r == ',' || unicode.IsSpace(r) {
				return -1
			}
			return r
		},
		s,
	))
}

// toString converts an arbitrary value to its string representation using
// fmt.Sprint; this mirrors v1's use of fmt.Sprint in TimingToDuration but
// preserves []byte→string and raw string cases for correctness.
func toString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	}
	return fmt.Sprint(v)
}

// timeNow is an indirection over time.Now that tests may override.
var timeNow = time.Now
