package appstats

import (
	"context"
	"io"
	"time"

	"github.com/joeycumines/go-appstats/v2/attr"
)

// Meter is the central entry point. It creates named instruments and
// carries default attributes plus lifecycle (Flush/Close).
//
// Meter implementations MUST be safe for concurrent use.
type Meter interface {
	io.Closer

	// Flush asks the Meter to push any buffered data to the underlying
	// sink(s). Meters that do not buffer MUST return nil.
	Flush() error

	// WithAttributes returns a child Meter with attrs pre-applied to
	// every instrument created from it.
	WithAttributes(attrs ...attr.KeyValue) Meter

	// --- synchronous instruments ---

	Int64Counter(name string, opts ...Option) Int64Counter
	Float64Counter(name string, opts ...Option) Float64Counter
	Int64UpDownCounter(name string, opts ...Option) Int64UpDownCounter
	Float64UpDownCounter(name string, opts ...Option) Float64UpDownCounter
	Int64Gauge(name string, opts ...Option) Int64Gauge
	Float64Gauge(name string, opts ...Option) Float64Gauge
	Int64Histogram(name string, opts ...Option) Int64Histogram
	Float64Histogram(name string, opts ...Option) Float64Histogram
	StringSet(name string, opts ...Option) StringSet

	// --- async / callback instruments ---

	// RegisterCallback registers cb to be called when observations are
	// needed (e.g. on scrape, or on flush for push-based exporters). The
	// returned Registration can be used to unregister.
	//
	// The provided instruments are observed by the callback; cb MUST only
	// call Observe on those instruments (or ones returned from their
	// derivative handles), and MUST NOT record to other instruments or
	// perform other side effects.
	//
	// An error is returned if any of the instruments do not support async
	// observation.
	RegisterCallback(cb Callback, insts ...Observable) (Registration, error)
}

// Callback is invoked by a Meter on demand to observe async instruments.
type Callback func(ctx context.Context, obs Observer) error

// Observer is passed to a Callback for it to record observations.
type Observer interface {
	ObserveInt64(o Int64Observable, v int64, attrs ...attr.KeyValue)
	ObserveFloat64(o Float64Observable, v float64, attrs ...attr.KeyValue)
}

// Registration is the handle to an async callback registration.
type Registration interface {
	// Unregister removes the callback. It is safe to call multiple times.
	Unregister() error
}

// Observable marks instruments that can be observed from a callback.
type Observable interface{ observable() }

// Int64Observable is implemented by Int64Gauge / Int64UpDownCounter (which
// can be observed asynchronously).
type Int64Observable interface {
	Observable
	int64Observable()
}

// Float64Observable is implemented by Float64Gauge / Float64UpDownCounter.
type Float64Observable interface {
	Observable
	float64Observable()
}

// --- synchronous instruments ---

// Int64Counter is a monotonic counter of int64 values.
type Int64Counter interface {
	Name() string
	Unit() Unit
	Description() string
	Add(ctx context.Context, v int64, attrs ...attr.KeyValue)
	Handle(attrs ...attr.KeyValue) Int64CounterHandle
}

// Int64CounterHandle is a bound view of an Int64Counter with pre-applied
// attributes; recording on it is hot-path friendly.
type Int64CounterHandle interface {
	Add(ctx context.Context, v int64)
	Inc(ctx context.Context) // Add(1)
	With(attrs ...attr.KeyValue) Int64CounterHandle
}

// Float64Counter is a monotonic counter of float64 values.
type Float64Counter interface {
	Name() string
	Unit() Unit
	Description() string
	Add(ctx context.Context, v float64, attrs ...attr.KeyValue)
	Handle(attrs ...attr.KeyValue) Float64CounterHandle
}

// Float64CounterHandle is a bound Float64Counter.
type Float64CounterHandle interface {
	Add(ctx context.Context, v float64)
	Inc(ctx context.Context) // Add(1)
	With(attrs ...attr.KeyValue) Float64CounterHandle
}

// Int64UpDownCounter supports non-monotonic additive int64 values (in-flight
// requests, queue depth).
type Int64UpDownCounter interface {
	Int64Observable
	Name() string
	Unit() Unit
	Description() string
	Add(ctx context.Context, v int64, attrs ...attr.KeyValue)
	Handle(attrs ...attr.KeyValue) Int64UpDownCounterHandle
}

// Int64UpDownCounterHandle is a bound Int64UpDownCounter.
type Int64UpDownCounterHandle interface {
	Add(ctx context.Context, v int64)
	With(attrs ...attr.KeyValue) Int64UpDownCounterHandle
}

// Float64UpDownCounter is the float64 variant of Int64UpDownCounter.
type Float64UpDownCounter interface {
	Float64Observable
	Name() string
	Unit() Unit
	Description() string
	Add(ctx context.Context, v float64, attrs ...attr.KeyValue)
	Handle(attrs ...attr.KeyValue) Float64UpDownCounterHandle
}

// Float64UpDownCounterHandle is a bound Float64UpDownCounter.
type Float64UpDownCounterHandle interface {
	Add(ctx context.Context, v float64)
	With(attrs ...attr.KeyValue) Float64UpDownCounterHandle
}

// Int64Gauge records a point-in-time int64 value.
type Int64Gauge interface {
	Int64Observable
	Name() string
	Unit() Unit
	Description() string
	Set(ctx context.Context, v int64, attrs ...attr.KeyValue)
	Handle(attrs ...attr.KeyValue) Int64GaugeHandle
}

// Int64GaugeHandle is a bound Int64Gauge.
type Int64GaugeHandle interface {
	Set(ctx context.Context, v int64)
	With(attrs ...attr.KeyValue) Int64GaugeHandle
}

// Float64Gauge records a point-in-time float64 value.
type Float64Gauge interface {
	Float64Observable
	Name() string
	Unit() Unit
	Description() string
	Set(ctx context.Context, v float64, attrs ...attr.KeyValue)
	Handle(attrs ...attr.KeyValue) Float64GaugeHandle
}

// Float64GaugeHandle is a bound Float64Gauge.
type Float64GaugeHandle interface {
	Set(ctx context.Context, v float64)
	With(attrs ...attr.KeyValue) Float64GaugeHandle
}

// Int64Histogram records distributions of int64 values (e.g. sizes).
type Int64Histogram interface {
	Name() string
	Unit() Unit
	Description() string
	Record(ctx context.Context, v int64, attrs ...attr.KeyValue)
	Handle(attrs ...attr.KeyValue) Int64HistogramHandle
}

// Int64HistogramHandle is a bound Int64Histogram.
type Int64HistogramHandle interface {
	Record(ctx context.Context, v int64)
	// RecordDuration records a time.Duration as a histogram observation
	// in the histogram's unit. It supports the same value types as
	// NormalizeDuration.
	RecordDuration(ctx context.Context, v any)
	With(attrs ...attr.KeyValue) Int64HistogramHandle
}

// Float64Histogram records distributions of float64 values (e.g. latencies).
type Float64Histogram interface {
	Name() string
	Unit() Unit
	Description() string
	Record(ctx context.Context, v float64, attrs ...attr.KeyValue)
	Handle(attrs ...attr.KeyValue) Float64HistogramHandle
}

// Float64HistogramHandle is a bound Float64Histogram.
type Float64HistogramHandle interface {
	Record(ctx context.Context, v float64)
	// RecordDuration records a duration normalized to the histogram's unit.
	RecordDuration(ctx context.Context, v any)
	With(attrs ...attr.KeyValue) Float64HistogramHandle
}

// StringSet records set membership of string values (v1's Unique / DogStatsD
// "set" / StatsD "sets"). Adapters that do not natively support sets may
// fall back to counting unique hashed values.
type StringSet interface {
	Name() string
	Unit() Unit
	Description() string
	Add(ctx context.Context, v string, attrs ...attr.KeyValue)
	Handle(attrs ...attr.KeyValue) StringSetHandle
}

// StringSetHandle is a bound StringSet.
type StringSetHandle interface {
	Add(ctx context.Context, v string)
	With(attrs ...attr.KeyValue) StringSetHandle
}

// RecordDuration is a convenience that calls NormalizeDuration on v in the
// unit of h, then records it. Invalid durations are silently dropped,
// matching v1's "Timing of invalid values is ignored" behavior.
func RecordDuration[T interface {
	RecordDuration(context.Context, any)
}](ctx context.Context, h T, v any) {
	h.RecordDuration(ctx, v)
}

// DurationNormalizer configures how [RecordDuration] / [NormalizeDuration]
// interpret values.
type DurationNormalizer struct {
	// Unit is the target unit of the output.
	Unit Unit
	// DefaultMultiplier is the unit of raw numeric values when their unit
	// cannot otherwise be inferred. Defaults to time.Nanosecond for parity
	// with v1 when unset.
	DefaultMultiplier time.Duration
}

// NormalizeDuration converts v (which may be time.Duration, time.Time
// (treated as "time since v"), a numeric value (int/uint/float in
// DefaultMultiplier units), a string parseable by time.ParseDuration or as
// a big.Rat-compatible number) into a float64 in the normalizer's Unit.
//
// It returns (0, false) if v cannot be converted. This mirrors v1's
// TimingToDuration but generalized to any unit.
func (n DurationNormalizer) NormalizeDuration(v any) (float64, bool) {
	multi := n.DefaultMultiplier
	if multi <= 0 {
		multi = time.Nanosecond
	}
	d, ok := normalizeToDuration(v, multi)
	if !ok {
		return 0, false
	}
	switch n.Unit {
	case UnitNanoseconds, UnitDimensionless:
		return float64(d.Nanoseconds()), true
	case UnitMicroseconds:
		return float64(d.Nanoseconds()) / 1e3, true
	case UnitMilliseconds:
		return float64(d.Nanoseconds()) / 1e6, true
	case UnitSeconds:
		return d.Seconds(), true
	}
	// For non-time units, treat the input as already expressed in the
	// default multiplier: output = d / multi (so raw numbers pass through
	// unchanged).
	return float64(d) / float64(multi), true
}
