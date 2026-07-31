# AGENTS.md — go-appstats v2 Redesign

This file is the authoritative, constraints/requirements-only specification for the
redesign of `github.com/joeycumines/go-appstats` into a v2 module with a v1 shim.
It is intended for AI coding agents (and humans) working in this repository.

> Style guidance: token-efficient, no fluff, no content trivially discoverable from
> Go stdlib / Prometheus / OpenTelemetry / StatsD documentation. If a section below
> says "MUST", "MUST NOT", "SHOULD", "SHOULD NOT", or "MAY", those are used per RFC 2119.

## 1. Repository layout

```
/                        # v1 module  — github.com/joeycumines/go-appstats
├── go.mod               # v1 module file (MUST exist; v1 did not have one)
├── appstats.go          # package appstats  — v1 public surface, re-exported shim
├── statsd.go            # v1 StatsD implementation, implemented in terms of v2
├── appstats_test.go     # MUST continue to pass unchanged (public API behavior)
├── statsd_test.go       # MUST continue to pass unchanged
├── ... other v1 files ...
├── v2/                  # v2 module root — github.com/joeycumines/go-appstats/v2
│   ├── go.mod           # module github.com/joeycumines/go-appstats/v2
│   ├── doc.go           # package-level godoc
│   ├── core.go          # Core interfaces: Meter, Int64Counter, Int64Gauge, ...
│   ├── attr.go          # Key/Value attribute type (replaces v1's map-of-tags style)
│   ├── timer.go         # Timing support, duration normalization
│   ├── sanitize.go      # Key/name sanitization helpers
│   ├── key.go           # Name/key composition (bucket + attrs → exporter-specific key)
│   ├── unit.go          # Metric units (seconds, bytes, ...)
│   ├── option.go        # Functional options shared across implementations
│   ├── internal/        # Internal helpers only (no /v2/internal/* packages are public)
│   ├── adapters/        # Exporters (one sub-package per integration)
│   │   ├── statsd/      # StatsD (alexcesaro/statsd compatible) + DogStatsD/Influx tag support
│   │   ├── prometheus/  # prometheus/client_golang integration (Collector, Registerer)
│   │   ├── otel/        # OpenTelemetry metrics bridge (uses otel/metric API + SDK)
│   │   ├── discard/     # Noop exporter (always safe default)
│   │   ├── logz/        # logging exporter (for dev; structured logs)
│   │   └── multi/       # Fan-out to multiple Meters
│   └── bridge/          # Convenience bridges between v2 and other APIs
│       └── v1compat/    # Optional adapter that exposes a v2 Meter as a v1 Service
└── AGENTS.md            # this file
```

- The v1 module path MUST remain `github.com/joeycumines/go-appstats`.
- The v2 module path MUST be `github.com/joeycumines/go-appstats/v2` rooted at `./v2`.
- v1 MUST be a thin shim over v2. v1 sources MUST import `./v2/...` (or, after
  release, `github.com/joeycumines/go-appstats/v2`) for all non-trivial logic.
- v2 MUST NOT import v1. v2 MUST be designed greenfield and expose no types,
  functions, or variables that exist solely to serve v1 compatibility. v1 shim
  code MAY live in the v1 package or in `v2/bridge/v1compat`; if in v2 it MUST
  be clearly namespaced as compatibility-only.

## 2. Go version & language features

- v2 `go.mod` MUST declare `go 1.24` (or newer, whichever is current stable in
  CI) and SHOULD use Go features through 1.26 where they materially improve
  correctness, performance, or ergonomics, e.g.:
  - `range-over-func` iterators (`iter.Seq`, `iter.Seq2`) for attribute sets.
  - `slices`, `maps`, `cmp` stdlib packages (no external deps for these).
  - Generics for typed metric handles (e.g., `Counter[T]`, `Gauge[T]` where T
    is constrained to `int64 | float64`).
  - `log/slog` for any logging integration.
  - `context.Context` carried through recording APIs where appropriate.
- v1 `go.mod` MUST declare `go 1.22` (the minimum that can import a v2 module
  that uses range-over-func). v1 public signatures MUST NOT change in a way
  that breaks the existing test files.

## 3. v2 public surface — core design goals

v2 MUST preserve the *spirit* of v1:

- A **stateless name/attribute handle** type (analogous to v1's `Bucket`) that
  you pre-compose once and then call `.Count(n)`, `.Gauge(v)`, `.Timing(d)`,
  etc. on — no per-call map/attribute allocation on the hot path.
- Tag/attribute composition MUST be immutable (chaining returns a new handle,
  just like v1's `Bucket.Tag`).
- "Sanitize keys / names" MUST be a first-class concern (InfluxDB/Datadog
  conventions were v1's defaults; v2 generalizes this via `NameFunc`).
- Timing normalization (accepting `time.Duration`, `time.Time` (since-now),
  numeric values in a configurable unit, strings like `"1.5s"`, big.Rat-ish
  values) MUST be supported via helpers, not buried in a single exporter.

### 3.1 Core types (package `appstats` in v2)

The v2 root package MUST expose:

- `type Meter interface { ... }` — a factory for named metric instruments,
  analogous to an OTEL `Meter` or a Prometheus `Registerer`. MUST include:
  - `Int64Counter(name string, opts ...Option) Int64Counter`
  - `Float64Counter(name string, opts ...Option) Float64Counter`
  - `Int64UpDownCounter(name string, opts ...Option) Int64UpDownCounter`
  - `Float64UpDownCounter(name string, opts ...Option) Float64UpDownCounter`
  - `Int64Gauge(name string, opts ...Option) Int64Gauge`
  - `Float64Gauge(name string, opts ...Option) Float64Gauge`
  - `Int64Histogram(name string, opts ...Option) Int64Histogram`
  - `Float64Histogram(name string, opts ...Option) Float64Histogram`
  - `Callback(registrations ...CallbackRegistration) (Registration, error)`
    (for async/observer-style gauges, mirroring OTEL).
  - `Close() error` / `Flush() error` to mirror v1's `Service` lifecycle.
  - `WithAttributes(attrs ...attr.KeyValue) Meter` — returns a child Meter
    with default attributes pre-applied (replaces v1 "tagger" chaining at
    the Service level).
- Instrument interfaces (e.g., `Int64Counter`) MUST have:
  - `Add(ctx context.Context, v int64, attrs ...attr.KeyValue)`
  - `Handle(attrs ...attr.KeyValue) Int64CounterHandle` (returns a bound,
    attribute-frozen handle suitable for hot-path use — this is v2's
    spiritual successor to v1's `Bucket`).
- Handle interfaces MUST be allocation-friendly on the hot path. They
  support fluent attribute addition: `.With(attrs...) Handle` which returns
  a new bound handle.
- Gauges support `Set(...)`, Histograms support `Record(...)`, Counters
  support `Add(...)` (with a convenience `Inc()` = `Add(1)`).
- `Timing` is NOT a separate instrument kind; it is a semantic use of
  `Histogram` with a unit of `UnitMilliseconds`/`UnitSeconds` plus a
  package-level helper `RecordDuration(h Histogram, ctx context.Context,
  d any, opts ...DurationOption)` that performs the same normalization
  v1's `TimingToDuration` did.
- `Unique` / set-membership semantics MUST be represented: either via a
  first-class instrument kind `StringSet`/`StateSet` if exporters support
  it, or clearly documented as "emitted as a counter with the value hashed
  or quoted" for StatsD/DogStatsD.

### 3.2 Attributes (package `v2/attr`)

- Provide `type KeyValue struct { Key string; Value Value }` and a `Value`
  sum-type (string, bool, int64, float64) implemented via a sealed interface
  or via methods on Value (OTEL-style).
- Keys MUST be non-empty strings. Constructors MUST validate.
- Attribute sets MUST be de-duplicated by key (last-writer-wins within a
  single `With`/`Handle` call, matching v1's "last non-empty value wins"
  behavior after sanitization).
- A zero-allocation iterator over attributes MUST be provided via `iter.Seq`
  for use by exporters.

### 3.3 Naming & sanitization

- Exporters accept a `NameFunc func(name string, attrs []attr.KeyValue) (string, []attr.KeyValue, bool)`
  that can transform / filter / re-tag. The default MUST be a permissive
  passthrough. Sanitizing variants (Datadog, InfluxDB, Prometheus) live as
  constructors in their respective adapter packages.
- `SanitizeKey(value string, rules ...SanitizeRule) string` MUST be
  exposed from `v2` with v1's Datadog-esque default as `SanitizeDatadog`.
- Prometheus metric names are different (snake_case, `_total` suffix
  conventions for counters, etc.). The prometheus adapter MUST apply
  those conventions automatically while still allowing overrides.

### 3.4 Tagger parity

- v1's `Tagger` / `ApplyTaggers` concept MUST be supported: provide
  `type Labeler func(ctx context.Context) []attr.KeyValue` and a
  `Meter` option `WithLabelers(...Labeler)` that automatically enriches
  every recording with dynamically-resolved attributes.

## 4. Exporters (under `v2/adapters/`)

Each adapter MUST be its own Go package (so users don't pull in deps they
don't need):

### 4.1 `adapters/discard`

- `New() Meter` — fully noop, never errors, safe as a default.

### 4.2 `adapters/multi`

- `New(m ...Meter) Meter` — fans every operation out to all inner meters.
  Errors from `Close`/`Flush` are aggregated (first non-nil wins or joined
  with `errors.Join`). MUST short-circuit per-op with `discard` if `m` is
  empty.

### 4.3 `adapters/logz`

- Slog-based; emits structured logs per observation. Useful for local dev
  and tests. MUST NOT be used in production hot paths, but MUST be safe
  to construct.

### 4.4 `adapters/statsd`

- MUST support v1's target client (`github.com/alexcesaro/statsd` and the
  joeycumines fork) via a narrow interface so users can supply any
  implementation (v1's `StatsDClient` shape is the baseline — v2 MUST
  accept a superset that includes the extra methods v1 relied on).
- MUST support DogStatsD tag format (`#key:value,key:value`) and InfluxDB
  line-protocol tag format (`bucket,key=value`) via a `TagStyle` option.
- MUST support v1's key function via a `WithKeyFunc(BucketKeyFunc)`
  compatibility option.
- MUST preserve v1 `Unique` semantics (quoted string via `QuoteString`).
- MUST preserve v1 `Timing` unit default (numeric = nanoseconds in,
  integer milliseconds out to client).

### 4.5 `adapters/prometheus`

- Built on `github.com/prometheus/client_golang/prometheus`.
- Provide `New(opts ...PromOption) (appstats.Meter, prometheus.Collector)`
  — the returned `Collector` can be registered with any
  `prometheus.Registerer`.
- MUST support all instrument kinds:
  - Counter → `prometheus.CounterVec` (suffixed with `_total`).
  - UpDownCounter → `prometheus.GaugeVec`.
  - Gauge → `prometheus.GaugeVec`.
  - Histogram → `prometheus.HistogramVec`/`SummaryVec` configurable;
    default buckets chosen sensibly (seconds-scale for timings, bytes-scale
    for sizes, plus a generic default).
  - Async callbacks → `prometheus.NewGaugeFunc` etc. via collector
    callbacks invoked on scrape.
- MUST support exemplars when prom client does, attribute keys mapped
    to label names via `NameFunc` (sanitized to `[a-zA-Z_:][a-zA-Z0-9_:]*`).
- MUST enforce Prometheus label/name rules; invalid names MUST either be
    sanitized by default or produce a construction-time error (configurable).

### 4.6 `adapters/otel`

- Built on `go.opentelemetry.io/otel/metric` (the API) — does NOT depend
  on the SDK, allowing users to wire up any OTEL SDK they already use.
- Provide `New(provider metric.MeterProvider, opts ...OtelOption) appstats.Meter`.
- MUST map every v2 instrument kind 1:1 to the corresponding OTEL
  instrument: Counter ↔ Int64Counter/Float64Counter, UpDownCounter ↔
  UpDownCounter, Gauge ↔ ObservableGauge (with synchronous `Set`
  implemented via a per-handle observable + atomic or via sync gauge if
  available in the OTEL version used); Histogram ↔ Histogram.
- Attribute mapping MUST preserve types (bool, int, float, string) where
  OTEL supports them.
- Units MUST be passed through via `otelmetric.WithUnit`.
- MUST support async callbacks registered on the Meter.

### 4.7 `bridge/v1compat`

- Provide `NewService(m appstats.Meter) appstats_v1.Service` — i.e., an
  adapter that turns a v2 Meter back into a v1 Service/Bucket. This is
  used internally by the v1 shim, but MUST be exported so users who have
  v1-style helpers can run on top of v2.

## 5. v1 shim

- v1 MUST add a `go.mod` declaring module `github.com/joeycumines/go-appstats`.
- v1's existing public API (every exported identifier currently in
  `appstats.go` and `statsd.go`, including fields of `BucketInfo`, method
  sets of `Service`, `Bucket`, `StatsDClient`, type aliases/defined types,
  the `Tagger`, `BucketKeyFunc`, `DefaultBucketKeyFunc`, `NewBucketKeyFunc`,
  `NewStatsDService`, `TagMapStringInterface`, `TagMapInterfaceInterface`,
  `TagMapStringString`, `ApplyTaggers`, `SanitiseKey` (note British
  spelling — MUST be preserved exactly), `TimingToDuration`,
  `QuoteString`) MUST continue to compile and behave as before.
- Existing tests in `appstats_test.go` and `statsd_test.go` MUST pass
  unmodified. This is the compatibility contract.
- Internally, v1 MUST delegate:
  - `BucketInfo`, `Tag`, `SanitiseKey`, `QuoteString`, `TimingToDuration`,
    `stringToRat`, `NewBucketKeyFunc`, `DefaultBucketKeyFunc` MAY stay
    thin wrappers around v2 helpers (note `SanitiseKey` British spelling
    → wrapper around v2's `SanitizeDatadog`).
  - `statsDService` MUST be implemented by constructing a
    `v2/adapters/statsd` Meter and using `v2/bridge/v1compat.NewService`.
- v1 MUST NOT re-implement logic that exists in v2. One exception:
  trivial value-type glue (e.g., `fmt.Sprint`-ing interface{} keys) is
  fine to keep local if indirection would make the shim slower or harder
  to read.

## 6. Testing & quality gates

- `go test ./...` from the repo root MUST pass, covering both v1 and v2.
- v2 packages MUST have unit tests covering:
  - Core interfaces via a contract-test harness that each adapter runs
    against (a `metertest` package under v2 that exercises every
    instrument kind, every value type, and every error path).
  - Each adapter's exporter-specific behavior (StatsD wire output,
    Prometheus collector output via `promtest`, OTEL via
    `go.opentelemetry.io/otel/sdk/metric` in-memory reader).
  - Sanitization / naming rules.
  - Timing normalization (parity with v1's `TimingToDuration` test cases).
  - Attribute immutability and de-duplication semantics.
  - `multi` fan-out error aggregation.
- Race detector MUST be clean: `go test -race ./...` passes.
- `go vet ./...` MUST be clean.
- `gofmt -l .` MUST report no files out of format.
- v2 MUST NOT introduce any dependency that pulls in a transitive
  network-required init (each adapter's deps are isolated by being in
  separate packages).

## 7. Documentation

- Every exported identifier in v2 MUST have a complete godoc comment.
- v2 package doc (`v2/doc.go`) MUST clearly explain:
  - The difference between a Meter, an Instrument, and a Handle.
  - When to use each instrument kind.
  - How attributes/units/naming interact with exporters.
- `README.md` MUST be updated with:
  - A v2 quickstart.
  - A migration guide from v1 → v2.
  - A "v1 compatibility" section noting that the v1 API is still
    supported and implemented via v2.

## 8. Semver / release

- Adding v2 does NOT remove v1. v1 stays at v1.x.y indefinitely on the
  root module path. v2 is a new major and will be tagged `v2.0.0`.
- v1 tags and v2 tags coexist (standard Go multi-module repo tagging:
  `v2/...` tags point to v2 commits).
- Do NOT break v1's transitive API (no signature changes, no type
  removals).

## 9. Non-goals (explicitly out of scope for v2.0.0)

- Tracing (OTEL trace) integration — metrics only. v2 may expose hooks
  that let users bind to tracing, but v2.0.0 does not ship a tracing
  adapter.
- Push gateway / remote-write clients for Prometheus — users configure
  that via the Prometheus SDK; v2 only exposes a `Collector`.
- StatsD server implementation — client-side only.
- Backporting v2 APIs into v1 beyond what is needed for the shim.

## 10. Working practices for this branch

- Branch: `arena/019fb620-go-appstats` (tracked by this session). ALL
  commits and pushes MUST be to this branch.
- Commit message style: conventional commits (`feat(v2): ...`,
  `refactor(v1): ...`, `test: ...`, `docs: ...`, `chore: ...`).
- Commit small, push often.
- Do NOT commit editor backups, build outputs, or module caches.
- When in doubt about a naming/API choice, follow the OpenTelemetry
  metrics API conventions — it is the most "modern" and general of the
  supported targets, and StatsD/Prometheus adapters will deviate from
  it only where their wire formats require.
