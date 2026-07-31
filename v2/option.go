package appstats

import (
	"github.com/joeycumines/go-appstats/v2/attr"
)

// InstrumentConfig is the resolved configuration for a single instrument
// after applying all relevant options and meter-level defaults. Adapters
// consume this struct; they do not consume Option directly.
type InstrumentConfig struct {
	Description string
	Unit        Unit
	Buckets     []float64
	Attrs       attr.Set
	Labelers    []Labeler
	NameFunc    NameFunc
	enabled     *bool
}

// Enabled reports whether the instrument is enabled (default true).
func (c InstrumentConfig) Enabled() bool {
	if c.enabled == nil {
		return true
	}
	return *c.enabled
}

// MeterConfig is the resolved configuration for a Meter.
type MeterConfig struct {
	DefaultAttrs attr.Set
	Labelers     []Labeler
	NameFunc     NameFunc
}

// Option configures a Meter or an instrument at construction time. Options
// are applied in order; later options override earlier ones.
//
// Options implement two methods that are called by Meters/instruments at
// construction time. Implementations may mutate either or both configs;
// options that only apply to one (e.g. WithBuckets) leave the other
// unchanged.
type Option interface {
	// ApplyInstrumentConfig mutates ic to reflect this option, applied to
	// an instrument.
	ApplyInstrumentConfig(ic *InstrumentConfig)
	// ApplyMeterConfig mutates mc to reflect this option, applied to a
	// Meter.
	ApplyMeterConfig(mc *MeterConfig)
}

// ResolveInstrumentConfig starts from defaults (from a MeterConfig) and
// applies options, returning the resolved instrument config.
func ResolveInstrumentConfig(mc MeterConfig, opts []Option) InstrumentConfig {
	ic := InstrumentConfig{
		Attrs:    mc.DefaultAttrs,
		Labelers: append([]Labeler(nil), mc.Labelers...),
		NameFunc: mc.NameFunc,
	}
	for _, o := range opts {
		o.ApplyInstrumentConfig(&ic)
	}
	if ic.NameFunc == nil {
		ic.NameFunc = defaultNameFunc
	}
	return ic
}

// ResolveMeterConfig applies options to produce a MeterConfig, starting
// from an empty default.
func ResolveMeterConfig(opts []Option) MeterConfig {
	mc := MeterConfig{NameFunc: defaultNameFunc}
	for _, o := range opts {
		o.ApplyMeterConfig(&mc)
	}
	if mc.NameFunc == nil {
		mc.NameFunc = defaultNameFunc
	}
	return mc
}

// --- functional option helper ---

type optFn struct {
	inst func(*InstrumentConfig)
	meter func(*MeterConfig)
}

func (f optFn) ApplyInstrumentConfig(ic *InstrumentConfig) {
	if f.inst != nil {
		f.inst(ic)
	}
}
func (f optFn) ApplyMeterConfig(mc *MeterConfig) {
	if f.meter != nil {
		f.meter(mc)
	}
}

// WithDescription sets the instrument description.
func WithDescription(desc string) Option {
	return optFn{inst: func(ic *InstrumentConfig) { ic.Description = desc }}
}

// WithUnit sets the unit for an instrument.
func WithUnit(u Unit) Option {
	return optFn{inst: func(ic *InstrumentConfig) { ic.Unit = u }}
}

// WithBuckets sets explicit histogram bucket boundaries (no effect on
// non-histogram instruments).
func WithBuckets(bounds ...float64) Option {
	b := append([]float64(nil), bounds...)
	return optFn{inst: func(ic *InstrumentConfig) { ic.Buckets = b }}
}

// WithAttributes sets default attributes applied to every record. At the
// Meter level, every instrument inherits these; at the instrument level
// they merge with the meter's.
func WithAttributes(attrs ...attr.KeyValue) Option {
	set := attr.NewSet(attrs...)
	return optFn{
		inst:  func(ic *InstrumentConfig) { ic.Attrs = attr.Merge(ic.Attrs, set) },
		meter: func(mc *MeterConfig) { mc.DefaultAttrs = attr.Merge(mc.DefaultAttrs, set) },
	}
}

// WithLabelers registers dynamic labelers that are evaluated per-record
// (or per-scrape for async instruments).
func WithLabelers(l ...Labeler) Option {
	lbl := append([]Labeler(nil), l...)
	return optFn{
		inst:  func(ic *InstrumentConfig) { ic.Labelers = append(ic.Labelers, lbl...) },
		meter: func(mc *MeterConfig) { mc.Labelers = append(mc.Labelers, lbl...) },
	}
}

// WithNameFunc overrides the NameFunc at the meter or instrument level.
func WithNameFunc(nf NameFunc) Option {
	return optFn{
		inst:  func(ic *InstrumentConfig) { ic.NameFunc = nf },
		meter: func(mc *MeterConfig) { mc.NameFunc = nf },
	}
}

// WithEnabled controls whether an instrument is enabled. Disabled
// instruments are noops.
func WithEnabled(on bool) Option {
	b := on
	return optFn{inst: func(ic *InstrumentConfig) { ic.enabled = &b }}
}

// --- Labeler ---

// Labeler is called per observation (or per scrape for async instruments)
// to attach dynamically-resolved attributes.
type Labeler func() []attr.KeyValue

// --- NameFunc ---

// NameFunc transforms a metric name and its attributes into a backend-
// specific name and attribute set. Return ok=false to drop the record
// (matching v1's "bucket key returns ok=false" behavior). If nf is nil
// the exporter uses DefaultNameFunc (passthrough).
type NameFunc func(name string, attrs attr.Set) (outName string, outAttrs attr.Set, ok bool)

// DefaultNameFunc is the pass-through NameFunc.
func DefaultNameFunc() NameFunc { return defaultNameFunc }

func defaultNameFunc(name string, attrs attr.Set) (string, attr.Set, bool) {
	return name, attrs, true
}

// ComposeNameFuncs chains fns in order, passing the output of each to the
// input of the next. If any fn returns ok=false, the composition stops and
// returns ok=false.
func ComposeNameFuncs(fns ...NameFunc) NameFunc {
	if len(fns) == 0 {
		return defaultNameFunc
	}
	return func(name string, attrs attr.Set) (string, attr.Set, bool) {
		curName, curAttrs := name, attrs
		for _, fn := range fns {
			if fn == nil {
				continue
			}
			n, a, ok := fn(curName, curAttrs)
			if !ok {
				return "", attr.Set{}, false
			}
			curName, curAttrs = n, a
		}
		return curName, curAttrs, true
	}
}
