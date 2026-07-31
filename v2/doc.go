// Package appstats is a modern, modular, exporter-agnostic metrics API for Go.
//
// It is the v2 redesign of github.com/joeycumines/go-appstats. The v2 API is
// built from three core abstractions:
//
//   - A [Meter] is a factory for named metric instruments bound to a
//     particular exporter (or to several exporters, via [github.com/joeycumines/go-appstats/v2/adapters/multi]).
//   - An instrument (e.g. [Int64Counter], [Float64Histogram]) represents a
//     single named metric and knows how to record individual observations.
//   - A handle (e.g. [Int64CounterHandle]) is a bound view of an instrument
//     that has a fixed set of pre-applied attributes; recording on a handle
//     is allocation-free on the hot path, mirroring the ergonomics of v1's
//     Bucket.
//
// Out-of-the-box adapters ship in sub-packages for StatsD / DogStatsD /
// InfluxDB line protocol ([github.com/joeycumines/go-appstats/v2/adapters/statsd]),
// Prometheus ([github.com/joeycumines/go-appstats/v2/adapters/prometheus]),
// OpenTelemetry ([github.com/joeycumines/go-appstats/v2/adapters/otel]), a
// noop sink ([github.com/joeycumines/go-appstats/v2/adapters/discard]), a
// structured-log sink ([github.com/joeycumines/go-appstats/v2/adapters/logz]),
// and fan-out ([github.com/joeycumines/go-appstats/v2/adapters/multi]).
//
// A compatibility adapter that exposes a v2 [Meter] as a v1
// github.com/joeycumines/go-appstats.Service lives in
// [github.com/joeycumines/go-appstats/v2/bridge/v1compat]; it is used by
// the v1 package itself, which is now a thin shim over v2.
//
// # Instrument kinds
//
//   - Counter        : monotonic, non-decreasing (request count, bytes sent).
//   - UpDownCounter  : non-monotonic additive (in-flight requests).
//   - Gauge          : point-in-time value (current queue depth).
//   - Histogram      : distribution of values (request latency, payload size).
//
// Timing (latency) is a histogram with unit [UnitMilliseconds] or [UnitSeconds];
// use [RecordDuration] for the same value-normalization behavior v1's
// TimingToDuration provided.
//
// Unique / set-membership semantics are represented as a [StringSet]
// instrument which adapters can map to StatsD "unique" / DogStatsD "set" /
// OTEL "exponential histogram with string-hash bucketing" as appropriate.
//
// # Attributes
//
// Attributes are typed key/value pairs (see the [attr] sub-package), not
// bare strings. They are immutable; adding an attribute to a [Meter] or a
// handle returns a new instance with the attribute appended. Attributes are
// de-duplicated by key with last-writer-wins semantics, matching v1's
// "last non-empty value after sanitization" behavior.
//
// # Naming & sanitization
//
// Metric names and attribute keys are validated at construction time where
// possible, but exporters ultimately own name/label sanitization for their
// target system. Adapter packages provide NameFunc and sanitizer helpers
// tailored to each backend's rules (Datadog, InfluxDB, Prometheus, OTEL).
package appstats
