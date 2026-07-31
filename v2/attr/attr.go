// Package attr defines the attribute (key/value) type used throughout
// the v2 appstats API.
//
// Attributes are typed (string, bool, int64, float64). They are immutable,
// comparable, and safe for concurrent use.
package attr

import (
	"cmp"
	"fmt"
	"iter"
	"math"
	"slices"
	"sort"
)

// Key identifies an attribute. An empty key is not valid; constructors
// will panic if given an empty key.
type Key string

// Valid reports whether k is a non-empty key.
func (k Key) Valid() bool { return k != "" }

// String returns the key as a string.
func (k Key) String() string { return string(k) }

// Kind enumerates the types a Value can hold.
type Kind uint8

const (
	KindEmpty   Kind = iota
	KindString        // string value
	KindBool          // bool value
	KindInt64         // int64 value
	KindFloat64       // float64 value
)

// String returns a human-readable name for the kind.
func (k Kind) String() string {
	switch k {
	case KindEmpty:
		return "empty"
	case KindString:
		return "string"
	case KindBool:
		return "bool"
	case KindInt64:
		return "int64"
	case KindFloat64:
		return "float64"
	default:
		return fmt.Sprintf("kind(%d)", int(k))
	}
}

// Value is an immutable attribute value. The zero value is an empty/invalid
// value. Use one of the String/Bool/Int64/Float64 constructors to produce
// a non-empty value.
type Value struct {
	_ [0]func() // not comparable; use Equal
	k Kind
	s string
	b bool
	i int64
	f float64
}

// Equal reports whether two values are of the same kind and hold the same
// underlying value.
func (v Value) Equal(o Value) bool {
	if v.k != o.k {
		return false
	}
	switch v.k {
	case KindEmpty:
		return true
	case KindString:
		return v.s == o.s
	case KindBool:
		return v.b == o.b
	case KindInt64:
		return v.i == o.i
	case KindFloat64:
		return v.f == o.f || (math.IsNaN(v.f) && math.IsNaN(o.f))
	}
	return false
}

// Kind returns the value's kind.
func (v Value) Kind() Kind { return v.k }

// Empty reports whether v is the zero / empty value.
func (v Value) Empty() bool { return v.k == KindEmpty }

// AsString returns the string value, or "" if the kind is not string.
func (v Value) AsString() string {
	if v.k == KindString {
		return v.s
	}
	return ""
}

// AsBool returns the bool value, or false if the kind is not bool.
func (v Value) AsBool() bool {
	if v.k == KindBool {
		return v.b
	}
	return false
}

// AsInt64 returns the int64 value, or 0 if the kind is not int64.
func (v Value) AsInt64() int64 {
	if v.k == KindInt64 {
		return v.i
	}
	return 0
}

// AsFloat64 returns the float64 value, or 0 if the kind is not float64.
func (v Value) AsFloat64() float64 {
	if v.k == KindFloat64 {
		return v.f
	}
	return 0
}

// String returns a debug representation of the value. It is not necessarily
// stable and should not be used for serialization.
func (v Value) String() string {
	switch v.k {
	case KindEmpty:
		return "<empty>"
	case KindString:
		return fmt.Sprintf("%q", v.s)
	case KindBool:
		return fmt.Sprint(v.b)
	case KindInt64:
		return fmt.Sprint(v.i)
	case KindFloat64:
		return fmt.Sprint(v.f)
	}
	return "<invalid>"
}

// Constructors:

// String returns a string value.
func String(s string) Value { return Value{k: KindString, s: s} }

// Bool returns a bool value.
func Bool(b bool) Value { return Value{k: KindBool, b: b} }

// Int64 returns an int64 value.
func Int64(i int64) Value { return Value{k: KindInt64, i: i} }

// Float64 returns a float64 value. NaN and ±Inf are allowed.
func Float64(f float64) Value { return Value{k: KindFloat64, f: f} }

// Any converts a Go value into an attribute Value using reasonable defaults:
//
//   - bool → Bool
//   - int, int8..int64, uint, uint8..uint32 → Int64 (uint64 values > math.MaxInt64 become Float64)
//   - uint64 → Int64 if it fits, else Float64
//   - float32/float64 → Float64
//   - string → String
//   - fmt.Stringer → String(v.String())
//   - nil → empty Value
//   - anything else → String(fmt.Sprint(v))
func Any(v any) Value {
	switch x := v.(type) {
	case nil:
		return Value{}
	case bool:
		return Bool(x)
	case int:
		return Int64(int64(x))
	case int8:
		return Int64(int64(x))
	case int16:
		return Int64(int64(x))
	case int32:
		return Int64(int64(x))
	case int64:
		return Int64(x)
	case uint:
		return Int64(int64(x))
	case uint8:
		return Int64(int64(x))
	case uint16:
		return Int64(int64(x))
	case uint32:
		return Int64(int64(x))
	case uint64:
		if x > math.MaxInt64 {
			return Float64(float64(x))
		}
		return Int64(int64(x))
	case float32:
		return Float64(float64(x))
	case float64:
		return Float64(x)
	case string:
		return String(x)
	case fmt.Stringer:
		return String(x.String())
	}
	return String(fmt.Sprint(v))
}

// KeyValue is an immutable attribute pair.
type KeyValue struct {
	Key   Key
	Value Value
}

// Valid reports whether kv has a non-empty key and non-empty value.
func (kv KeyValue) Valid() bool {
	return kv.Key.Valid() && !kv.Value.Empty()
}

// Equal reports whether two KeyValues are equal (same key and equal value).
func (kv KeyValue) Equal(o KeyValue) bool {
	return kv.Key == o.Key && kv.Value.Equal(o.Value)
}

// String returns a debug representation of the pair.
func (kv KeyValue) String() string {
	return fmt.Sprintf("%s=%s", kv.Key, kv.Value)
}

// Constructors for KeyValues:

// String returns KeyValue{Key(k), String(v)}. It panics if k is empty.
func KVString(k, v string) KeyValue { mustKey(k); return KeyValue{Key: Key(k), Value: String(v)} }

// KVBool returns KeyValue{Key(k), Bool(v)}. It panics if k is empty.
func KVBool(k string, v bool) KeyValue { mustKey(k); return KeyValue{Key: Key(k), Value: Bool(v)} }

// KVInt64 returns KeyValue{Key(k), Int64(v)}. It panics if k is empty.
func KVInt64(k string, v int64) KeyValue { mustKey(k); return KeyValue{Key: Key(k), Value: Int64(v)} }

// KVFloat64 returns KeyValue{Key(k), Float64(v)}. It panics if k is empty.
func KVFloat64(k string, v float64) KeyValue { mustKey(k); return KeyValue{Key: Key(k), Value: Float64(v)} }

// KVAny returns KeyValue{Key(k), Any(v)}. It panics if k is empty.
func KVAny(k string, v any) KeyValue { mustKey(k); return KeyValue{Key: Key(k), Value: Any(v)} }

func mustKey(k string) {
	if k == "" {
		panic("appstats/attr: empty attribute key")
	}
}

// Set is an immutable, de-duplicated set of KeyValues. It is the primary
// way to carry attribute collections; lookups are O(n) for small n, but
// for construction-time convenience a Set preserves insertion order while
// de-duplicating by key (last-writer-wins).
type Set struct {
	// stored in insertion order, unique by key; last-writer-wins on construction
	pairs []KeyValue
}

// Empty reports whether the set holds no attributes.
func (s Set) Empty() bool { return len(s.pairs) == 0 }

// Len returns the number of attributes in the set.
func (s Set) Len() int { return len(s.pairs) }

// Get returns the value for key k and true if present, else the zero Value and false.
func (s Set) Get(k Key) (Value, bool) {
	// iterate in reverse so the "last-writer-wins" value wins (which is
	// also the one kept in s.pairs by the constructors below).
	for i := len(s.pairs) - 1; i >= 0; i-- {
		if s.pairs[i].Key == k {
			return s.pairs[i].Value, true
		}
	}
	return Value{}, false
}

// All returns an iterator over pairs in insertion order.
func (s Set) All() iter.Seq[KeyValue] {
	return func(yield func(KeyValue) bool) {
		for _, kv := range s.pairs {
			if !yield(kv) {
				return
			}
		}
	}
}

// Sorted returns an iterator over pairs in lexicographic key order. Useful
// for stable-map / wire-format use cases.
func (s Set) Sorted() iter.Seq[KeyValue] {
	sorted := slices.Clone(s.pairs)
	sort.SliceStable(sorted, func(i, j int) bool {
		return cmp.Compare(string(sorted[i].Key), string(sorted[j].Key)) < 0
	})
	return func(yield func(KeyValue) bool) {
		for _, kv := range sorted {
			if !yield(kv) {
				return
			}
		}
	}
}

// Pairs returns a copy of the underlying slice.
func (s Set) Pairs() []KeyValue { return slices.Clone(s.pairs) }

// Equal reports whether two sets contain the same key/value pairs (order-independent).
func (s Set) Equal(o Set) bool {
	if len(s.pairs) != len(o.pairs) {
		return false
	}
	for _, kv := range s.pairs {
		v, ok := o.Get(kv.Key)
		if !ok || !v.Equal(kv.Value) {
			return false
		}
	}
	return true
}

// With returns a new Set containing s's attributes plus kvs. Duplicate keys
// are resolved last-writer-wins across kvs and against s.
func (s Set) With(kvs ...KeyValue) Set {
	if len(kvs) == 0 {
		return s
	}
	// Start with a copy of s.pairs.
	out := make([]KeyValue, len(s.pairs), len(s.pairs)+len(kvs))
	copy(out, s.pairs)
	// Drop any existing entries for keys that appear in kvs, last-writer-wins.
	seenIdx := make(map[Key]int, len(out)+len(kvs))
	for i, kv := range out {
		if kv.Value.Empty() {
			// skip invalid entries (shouldn't happen, but be defensive)
			continue
		}
		seenIdx[kv.Key] = i
	}
	for _, kv := range kvs {
		if !kv.Valid() {
			// skip invalid entries
			continue
		}
		if idx, ok := seenIdx[kv.Key]; ok {
			out[idx] = kv
			continue
		}
		seenIdx[kv.Key] = len(out)
		out = append(out, kv)
	}
	return Set{pairs: out}
}

// NewSet builds a Set from pairs with last-writer-wins deduplication.
func NewSet(kvs ...KeyValue) Set {
	return (Set{}).With(kvs...)
}

// Merge returns a new Set containing all attributes from each provided set
// in order, last-writer-wins on key collisions.
func Merge(sets ...Set) Set {
	var s Set
	for _, x := range sets {
		s = s.With(x.pairs...)
	}
	return s
}
