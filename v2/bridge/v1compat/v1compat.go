// Package v1compat provides adapters between v2 appstats types and the
// v1 github.com/joeycumines/go-appstats API. It is used by the v1 package
// itself to implement v1 in terms of v2, and is exported so users can
// adapt any v2 Meter into the v1 Service/Bucket shape.
//
// This package deliberately depends only on the v2 API and on the
// "interface shape" of v1's Service/Bucket — it does NOT import v1, to
// avoid a module cycle. Instead it defines minimal interface shims that
// v1 satisfies, and v1 wraps them in its own concrete types.
package v1compat

import (
	"context"
	"fmt"

	appstats "github.com/joeycumines/go-appstats/v2"
	"github.com/joeycumines/go-appstats/v2/attr"
)

// V1Service is the minimal interface the v1 package expects (matching
// v1's appstats.Service). It is duplicated here to avoid importing v1.
type V1Service interface {
	Close() error
	Flush() error
	Bucket(bucket interface{}) V1Bucket
}

// V1Bucket matches v1's appstats.Bucket.
type V1Bucket interface {
	Tag(key interface{}, values ...interface{}) V1Bucket
	Count(n interface{})
	Increment()
	Gauge(value interface{})
	Histogram(value interface{})
	Unique(value interface{})
	Timing(value interface{})
}

// V1StatsDClient matches v1's appstats.StatsDClient. The v1 package uses
// this to preserve the original wire behavior; v1 compat provides its
// own StatsD-backed v2 Meter in v2/adapters/statsd, so this interface
// exists only for the legacy-v1 path.
type V1StatsDClient interface {
	Close()
	Count(bucket string, n interface{})
	Flush()
	Gauge(bucket string, value interface{})
	Histogram(bucket string, value interface{})
	Increment(bucket string)
	Timing(bucket string, value interface{})
	Unique(bucket string, value string)
}

// NewService wraps a v2 Meter as a minimal v1-compatible service.
// The returned value satisfies V1Service.
func NewService(m appstats.Meter) V1Service {
	if m == nil {
		panic("v1compat: nil meter")
	}
	// We use a single counter "v1.stats" with bucket as an attribute
	// would be wrong; instead we expose a new counter/gauge/histogram/set
	// per bucket name on demand, with tags as attributes.
	return &service{m: m}
}

type service struct {
	m appstats.Meter
}

func (s *service) Close() error { return s.m.Close() }
func (s *service) Flush() error { return s.m.Flush() }

func (s *service) Bucket(bucket interface{}) V1Bucket {
	name := toStr(bucket)
	return &bucket{
		m:      s.m,
		name:   name,
		attrs:  attr.Set{},
	}
}

type bucket struct {
	m     appstats.Meter
	name  string
	attrs attr.Set
}

func (b *bucket) Tag(key interface{}, values ...interface{}) V1Bucket {
	// v1 semantics: append values; key is fmt.Sprint(key), values are
	// each fmt.Sprint(value) appended in order. The "last non-empty after
	// sanitization" semantic is deferred to the NameFunc/sanitizer of
	// the underlying adapter. For the general case we store a synthetic
	// multi-value attribute; the v1compat shim handles multiple values
	// per key by emitting them as repeated attributes of the same key
	// (attrs de-dup last-writer-wins per KeyValue, so multiple values
	// become the last value — mirroring v1's "last non-empty value wins
	// after sanitization" behavior).
	nb := &bucket{m: b.m, name: b.name, attrs: b.attrs}
	k := toStr(key)
	if len(values) == 0 {
		// v1 allowed tags with no values (just to ensure key exists).
		nb.attrs = nb.attrs.With(attr.KVString(k, ""))
		return nb
	}
	// Append each value as its own KeyValue (last-writer-wins keeps the
	// last value, as in v1).
	cur := nb.attrs
	for _, v := range values {
		cur = cur.With(attr.KVAny(k, v))
	}
	nb.attrs = cur
	return nb
}

func (b *bucket) Count(n interface{}) {
	v := asInt64(n)
	b.m.Int64Counter(b.name).Add(context.Background(), v, b.attrs.Pairs()...)
}

func (b *bucket) Increment() {
	b.m.Int64Counter(b.name).Add(context.Background(), 1, b.attrs.Pairs()...)
}

func (b *bucket) Gauge(value interface{}) {
	// v1 Gauge accepted any value; we try int first, then float.
	if i, ok := tryInt64(value); ok {
		b.m.Int64Gauge(b.name).Set(context.Background(), i, b.attrs.Pairs()...)
		return
	}
	f := asFloat64(value)
	b.m.Float64Gauge(b.name).Set(context.Background(), f, b.attrs.Pairs()...)
}

func (b *bucket) Histogram(value interface{}) {
	if i, ok := tryInt64(value); ok {
		b.m.Int64Histogram(b.name).Record(context.Background(), i, b.attrs.Pairs()...)
		return
	}
	f := asFloat64(value)
	b.m.Float64Histogram(b.name).Record(context.Background(), f, b.attrs.Pairs()...)
}

func (b *bucket) Unique(value interface{}) {
	b.m.StringSet(b.name).Add(context.Background(), toStr(value), b.attrs.Pairs()...)
}

func (b *bucket) Timing(value interface{}) {
	// v1 Timing: value is interpreted as a duration using a nanosecond
	// default multiplier, then sent to client.Timing(bucket, ms:int64).
	// In v2 terms, that's a millisecond-unit histogram.
	h := b.m.Float64Histogram(b.name, appstats.WithUnit(appstats.UnitMilliseconds))
	h.Handle(b.attrs.Pairs()...).RecordDuration(context.Background(), value)
}

func toStr(v interface{}) string {
	if v == nil {
		return ""
	}
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	}
	return sprint(v)
}

func asInt64(v interface{}) int64 {
	if i, ok := tryInt64(v); ok {
		return i
	}
	return int64(asFloat64(v))
}

func tryInt64(v interface{}) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int8:
		return int64(x), true
	case int16:
		return int64(x), true
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case uint:
		return int64(x), true
	case uint8:
		return int64(x), true
	case uint16:
		return int64(x), true
	case uint32:
		return int64(x), true
	}
	return 0, false
}

func asFloat64(v interface{}) float64 {
	switch x := v.(type) {
	case float32:
		return float64(x)
	case float64:
		return x
	case int:
		return float64(x)
	case int8:
		return float64(x)
	case int16:
		return float64(x)
	case int32:
		return float64(x)
	case int64:
		return float64(x)
	case uint:
		return float64(x)
	case uint8:
		return float64(x)
	case uint16:
		return float64(x)
	case uint32:
		return float64(x)
	case uint64:
		return float64(x)
	}
	// fallback: parse via DurationNormalizer then convert; but for
	// non-numeric gauge/histogram values, v1 passes them straight
	// through via fmt.Sprint. We return 0 for unknown types.
	return 0
}

// sprint is an indirection over fmt.Sprint to keep call sites uniform.
func sprint(v any) string {
	return fmt.Sprint(v)
}

