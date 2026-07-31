// Package kernel provides a reusable implementation of the v2 Meter and
// all instrument/handle types on top of a narrow Receiver interface.
// Adapter packages embed a *kernel.Meter to get consistent option
// resolution, handle chaining, labeler evaluation, and NameFunc behavior.
package kernel

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"time"

	appstats "github.com/joeycumines/go-appstats/v2"
	"github.com/joeycumines/go-appstats/v2/attr"
)

// Receiver is the backend sink contract. Implementations MUST be safe for
// concurrent use.
type Receiver interface {
	// Receive delivers one observation. meta is the resolved metadata
	// (name, unit, kind, resolved attrs); op identifies the operation;
	// value carries the observation payload.
	//
	// After Receive returns, meta and value must not be retained.
	Receive(ctx context.Context, meta *Meta, op Op, value Value)
	Flush() error
	io.Closer
}

// Op identifies the kind of observation.
type Op uint8

const (
	OpAdd       Op = iota // counter / updowncounter — delta add
	OpSet                 // gauge — set absolute value
	OpRecord              // histogram — record sample
	OpAddString           // stringset — add member
)

// Value is a tagged observation value.
type Value struct {
	I int64
	F float64
	S string
}

// Meta is per-instrument metadata (already name-func-resolved when passed to
// Receive).
type Meta struct {
	Name        string
	Unit        appstats.Unit
	Description string
	Kind        Kind
	Attrs       attr.Set
	Buckets     []float64
}

// Kind is the instrument kind.
type Kind uint8

const (
	KindCounter Kind = iota
	KindUpDownCounter
	KindGauge
	KindHistogram
	KindStringSet
)

// String returns a human-readable label for the kind.
func (k Kind) String() string {
	switch k {
	case KindCounter:
		return "counter"
	case KindUpDownCounter:
		return "updowncounter"
	case KindGauge:
		return "gauge"
	case KindHistogram:
		return "histogram"
	case KindStringSet:
		return "stringset"
	}
	return "unknown"
}

// String returns a human-readable label for the op.
func (o Op) String() string {
	switch o {
	case OpAdd:
		return "add"
	case OpSet:
		return "set"
	case OpRecord:
		return "record"
	case OpAddString:
		return "addstring"
	}
	return "unknown"
}

// Op returns the default Op for this Kind.
func (k Kind) Op() Op {
	switch k {
	case KindCounter, KindUpDownCounter:
		return OpAdd
	case KindGauge:
		return OpSet
	case KindHistogram:
		return OpRecord
	case KindStringSet:
		return OpAddString
	}
	return OpAdd
}

// Meter implements appstats.Meter.
type Meter struct {
	recv Receiver
	cfg  appstats.MeterConfig

	mu       sync.Mutex
	inst64   map[instKey]*int64Base
	instF64  map[instKey]*float64Base
	instStr  map[instKey]*stringSetBase
	cbs      []*callbackReg
	children []*Meter
	closed   atomic.Bool
}

type instKey struct {
	name string
	kind Kind
}

// NewMeter returns a Meter that delivers observations to recv.
func NewMeter(recv Receiver, cfg appstats.MeterConfig) *Meter {
	if recv == nil {
		panic("kernel: nil receiver")
	}
	if cfg.NameFunc == nil {
		cfg.NameFunc = appstats.DefaultNameFunc()
	}
	return &Meter{
		recv:    recv,
		cfg:     cfg,
		inst64:  map[instKey]*int64Base{},
		instF64: map[instKey]*float64Base{},
		instStr: map[instKey]*stringSetBase{},
	}
}

// Config returns the meter-level config (read-only). Exported for use by
// adapters that wrap Meter.
func (m *Meter) Config() appstats.MeterConfig { return m.cfg }

// Close closes the receiver. After Close observations are dropped.
func (m *Meter) Close() error {
	if m.closed.Swap(true) {
		return nil
	}
	return m.recv.Close()
}

// Flush invokes async callbacks and flushes the receiver.
func (m *Meter) Flush() error {
	m.RunCallbacks(context.Background())
	return m.recv.Flush()
}

// WithAttributes returns a child Meter with extra default attributes.
func (m *Meter) WithAttributes(attrs ...attr.KeyValue) appstats.Meter {
	childCfg := m.cfg
	childCfg.DefaultAttrs = attr.Merge(childCfg.DefaultAttrs, attr.NewSet(attrs...))
	childCfg.Labelers = append([]appstats.Labeler(nil), m.cfg.Labelers...)
	child := NewMeter(m.recv, childCfg)
	m.mu.Lock()
	m.children = append(m.children, child)
	m.mu.Unlock()
	return child
}

// RunCallbacks invokes all active async callbacks. It is exported so pull-
// based adapters (prometheus, otel) can run callbacks at scrape/collect
// time.
func (m *Meter) RunCallbacks(ctx context.Context) {
	m.mu.Lock()
	cbs := append([]*callbackReg(nil), m.cbs...)
	m.mu.Unlock()
	obs := &observer{m: m}
	for _, r := range cbs {
		if !r.isActive() {
			continue
		}
		_ = r.cb(ctx, obs)
	}
	m.mu.Lock()
	kept := m.cbs[:0]
	for _, r := range m.cbs {
		if r.isActive() {
			kept = append(kept, r)
		}
	}
	m.cbs = kept
	m.mu.Unlock()
}

// Resolve performs labeler evaluation + namefunc application. It is
// exported for adapters that compose instruments outside of the kernel
// (e.g., prometheus's native Collector integration).
func (m *Meter) Resolve(meta Meta, cfg appstats.InstrumentConfig, extra attr.Set) (Meta, bool) {
	attrs := attr.Merge(cfg.Attrs, extra)
	for _, l := range cfg.Labelers {
		if l == nil {
			continue
		}
		if kvs := l(); len(kvs) > 0 {
			attrs = attrs.With(kvs...)
		}
	}
	nf := cfg.NameFunc
	if nf == nil {
		nf = m.cfg.NameFunc
	}
	if nf == nil {
		nf = appstats.DefaultNameFunc()
	}
	name, out, ok := nf(meta.Name, attrs)
	if !ok {
		return Meta{}, false
	}
	meta.Name = name
	meta.Attrs = out
	return meta, true
}

// Receive directly delivers an observation, bypassing the normal emit path.
// Used by async callbacks and by adapter-level glue. If Resolve is needed,
// callers should do that first and pass the resolved Meta.
func (m *Meter) Receive(ctx context.Context, meta *Meta, op Op, v Value) {
	if m.closed.Load() {
		return
	}
	m.recv.Receive(ctx, meta, op, v)
}

// --- instrument factories ---

func (m *Meter) Int64Counter(name string, opts ...appstats.Option) appstats.Int64Counter {
	ic := appstats.ResolveInstrumentConfig(m.cfg, opts)
	if !ic.Enabled() {
		return noopInt64Counter{name: name, unit: ic.Unit, desc: ic.Description}
	}
	return &int64Counter{int64Base: m.getInt64Base(KindCounter, name, ic)}
}
func (m *Meter) Float64Counter(name string, opts ...appstats.Option) appstats.Float64Counter {
	ic := appstats.ResolveInstrumentConfig(m.cfg, opts)
	if !ic.Enabled() {
		return noopFloat64Counter{name: name, unit: ic.Unit, desc: ic.Description}
	}
	return &float64Counter{float64Base: m.getFloat64Base(KindCounter, name, ic)}
}
func (m *Meter) Int64UpDownCounter(name string, opts ...appstats.Option) appstats.Int64UpDownCounter {
	ic := appstats.ResolveInstrumentConfig(m.cfg, opts)
	if !ic.Enabled() {
		return noopInt64UpDown{name: name, unit: ic.Unit, desc: ic.Description}
	}
	return &int64UpDown{int64Base: m.getInt64Base(KindUpDownCounter, name, ic)}
}
func (m *Meter) Float64UpDownCounter(name string, opts ...appstats.Option) appstats.Float64UpDownCounter {
	ic := appstats.ResolveInstrumentConfig(m.cfg, opts)
	if !ic.Enabled() {
		return noopFloat64UpDown{name: name, unit: ic.Unit, desc: ic.Description}
	}
	return &float64UpDown{float64Base: m.getFloat64Base(KindUpDownCounter, name, ic)}
}
func (m *Meter) Int64Gauge(name string, opts ...appstats.Option) appstats.Int64Gauge {
	ic := appstats.ResolveInstrumentConfig(m.cfg, opts)
	if !ic.Enabled() {
		return noopInt64Gauge{name: name, unit: ic.Unit, desc: ic.Description}
	}
	return &int64Gauge{int64Base: m.getInt64Base(KindGauge, name, ic)}
}
func (m *Meter) Float64Gauge(name string, opts ...appstats.Option) appstats.Float64Gauge {
	ic := appstats.ResolveInstrumentConfig(m.cfg, opts)
	if !ic.Enabled() {
		return noopFloat64Gauge{name: name, unit: ic.Unit, desc: ic.Description}
	}
	return &float64Gauge{float64Base: m.getFloat64Base(KindGauge, name, ic)}
}
func (m *Meter) Int64Histogram(name string, opts ...appstats.Option) appstats.Int64Histogram {
	ic := appstats.ResolveInstrumentConfig(m.cfg, opts)
	if !ic.Enabled() {
		return noopInt64Histo{name: name, unit: ic.Unit, desc: ic.Description}
	}
	return &int64Histo{int64Base: m.getInt64Base(KindHistogram, name, ic)}
}
func (m *Meter) Float64Histogram(name string, opts ...appstats.Option) appstats.Float64Histogram {
	ic := appstats.ResolveInstrumentConfig(m.cfg, opts)
	if !ic.Enabled() {
		return noopFloat64Histo{name: name, unit: ic.Unit, desc: ic.Description}
	}
	return &float64Histo{float64Base: m.getFloat64Base(KindHistogram, name, ic)}
}
func (m *Meter) StringSet(name string, opts ...appstats.Option) appstats.StringSet {
	ic := appstats.ResolveInstrumentConfig(m.cfg, opts)
	if !ic.Enabled() {
		return noopStringSet{name: name, unit: ic.Unit, desc: ic.Description}
	}
	return &stringSet{base: m.getStringSetBase(name, ic)}
}

func (m *Meter) RegisterCallback(cb appstats.Callback, insts ...appstats.Observable) (appstats.Registration, error) {
	if cb == nil {
		return noopReg{}, nil
	}
	for _, in := range insts {
		if in == nil {
			return nil, errors.New("kernel: nil observable")
		}
		switch in.(type) {
		case *int64Gauge, *float64Gauge, *int64UpDown, *float64UpDown:
			// ok
		default:
			return nil, errors.New("kernel: observable kind does not support async callbacks")
		}
	}
	r := &callbackReg{cb: cb}
	m.mu.Lock()
	m.cbs = append(m.cbs, r)
	m.mu.Unlock()
	return r, nil
}

func (m *Meter) getInt64Base(k Kind, name string, ic appstats.InstrumentConfig) *int64Base {
	key := instKey{name: name, kind: k}
	m.mu.Lock()
	defer m.mu.Unlock()
	if ex, ok := m.inst64[key]; ok {
		return ex
	}
	b := &int64Base{
		m:    m,
		kind: k,
		op:   k.Op(),
		meta: Meta{Name: name, Unit: ic.Unit, Description: ic.Description, Kind: k, Buckets: append([]float64(nil), ic.Buckets...)},
		cfg:  ic,
	}
	m.inst64[key] = b
	return b
}

func (m *Meter) getFloat64Base(k Kind, name string, ic appstats.InstrumentConfig) *float64Base {
	key := instKey{name: name, kind: k}
	m.mu.Lock()
	defer m.mu.Unlock()
	if ex, ok := m.instF64[key]; ok {
		return ex
	}
	b := &float64Base{
		m:    m,
		kind: k,
		op:   k.Op(),
		meta: Meta{Name: name, Unit: ic.Unit, Description: ic.Description, Kind: k, Buckets: append([]float64(nil), ic.Buckets...)},
		cfg:  ic,
	}
	m.instF64[key] = b
	return b
}

func (m *Meter) getStringSetBase(name string, ic appstats.InstrumentConfig) *stringSetBase {
	key := instKey{name: name, kind: KindStringSet}
	m.mu.Lock()
	defer m.mu.Unlock()
	if ex, ok := m.instStr[key]; ok {
		return ex
	}
	b := &stringSetBase{
		m:    m,
		meta: Meta{Name: name, Unit: ic.Unit, Description: ic.Description, Kind: KindStringSet},
		cfg:  ic,
	}
	m.instStr[key] = b
	return b
}

// --- bases: shared state between an instrument and its handles ---

type int64Base struct {
	m    *Meter
	kind Kind
	op   Op
	meta Meta
	cfg  appstats.InstrumentConfig
}

type float64Base struct {
	m    *Meter
	kind Kind
	op   Op
	meta Meta
	cfg  appstats.InstrumentConfig
}

type stringSetBase struct {
	m    *Meter
	meta Meta
	cfg  appstats.InstrumentConfig
}

func (b *int64Base) emit(ctx context.Context, extra attr.Set, v int64) {
	meta, ok := b.m.Resolve(b.meta, b.cfg, extra)
	if !ok {
		return
	}
	b.m.Receive(ctx, &meta, b.op, Value{I: v})
}

func (b *float64Base) emit(ctx context.Context, extra attr.Set, v float64) {
	meta, ok := b.m.Resolve(b.meta, b.cfg, extra)
	if !ok {
		return
	}
	b.m.Receive(ctx, &meta, b.op, Value{F: v})
}

func (b *stringSetBase) emit(ctx context.Context, extra attr.Set, v string) {
	meta, ok := b.m.Resolve(b.meta, b.cfg, extra)
	if !ok {
		return
	}
	b.m.Receive(ctx, &meta, OpAddString, Value{S: v})
}

// observable markers are inherited via *int64Base which exposes
// observableMarker/int64Observable (see below).
var _ appstats.Int64Observable = (*int64UpDown)(nil)
var _ appstats.Int64Observable = (*int64Gauge)(nil)
var _ appstats.Float64Observable = (*float64UpDown)(nil)
var _ appstats.Float64Observable = (*float64Gauge)(nil)

func (*int64Base) observable()    {}
func (*int64Base) int64Observable()     {}
func (*float64Base) observable()  {}
func (*float64Base) float64Observable() {}

// --- int64 instruments / handles ---

type int64Counter struct{ *int64Base }

func (c *int64Counter) Add(ctx context.Context, v int64, attrs ...attr.KeyValue) {
	c.emit(ctx, attr.NewSet(attrs...), v)
}
func (c *int64Counter) Handle(attrs ...attr.KeyValue) appstats.Int64CounterHandle {
	return &int64CounterHandle{b: c.int64Base, set: attr.NewSet(attrs...)}
}

type int64CounterHandle struct {
	b   *int64Base
	set attr.Set
}

func (h *int64CounterHandle) Add(ctx context.Context, v int64) { h.b.emit(ctx, h.set, v) }
func (h *int64CounterHandle) Inc(ctx context.Context)          { h.Add(ctx, 1) }
func (h *int64CounterHandle) With(attrs ...attr.KeyValue) appstats.Int64CounterHandle {
	return &int64CounterHandle{b: h.b, set: h.set.With(attrs...)}
}

type int64UpDown struct{ *int64Base }

func (c *int64UpDown) Add(ctx context.Context, v int64, attrs ...attr.KeyValue) {
	c.emit(ctx, attr.NewSet(attrs...), v)
}
func (c *int64UpDown) Handle(attrs ...attr.KeyValue) appstats.Int64UpDownCounterHandle {
	return &int64UDCWrap{b: c.int64Base, set: attr.NewSet(attrs...)}
}

type int64UDCWrap struct {
	b   *int64Base
	set attr.Set
}

func (h *int64UDCWrap) Add(ctx context.Context, v int64) { h.b.emit(ctx, h.set, v) }
func (h *int64UDCWrap) With(attrs ...attr.KeyValue) appstats.Int64UpDownCounterHandle {
	return &int64UDCWrap{b: h.b, set: h.set.With(attrs...)}
}

type int64Gauge struct{ *int64Base }

func (g *int64Gauge) Set(ctx context.Context, v int64, attrs ...attr.KeyValue) {
	g.emit(ctx, attr.NewSet(attrs...), v)
}
func (g *int64Gauge) Handle(attrs ...attr.KeyValue) appstats.Int64GaugeHandle {
	return &int64GaugeHandle{b: g.int64Base, set: attr.NewSet(attrs...)}
}

type int64GaugeHandle struct {
	b   *int64Base
	set attr.Set
}

func (h *int64GaugeHandle) Set(ctx context.Context, v int64) { h.b.emit(ctx, h.set, v) }
func (h *int64GaugeHandle) With(attrs ...attr.KeyValue) appstats.Int64GaugeHandle {
	return &int64GaugeHandle{b: h.b, set: h.set.With(attrs...)}
}

type int64Histo struct{ *int64Base }

func (h *int64Histo) Record(ctx context.Context, v int64, attrs ...attr.KeyValue) {
	h.emit(ctx, attr.NewSet(attrs...), v)
}
func (h *int64Histo) Handle(attrs ...attr.KeyValue) appstats.Int64HistogramHandle {
	return &int64HistoHandle{b: h.int64Base, set: attr.NewSet(attrs...), dn: durationNormalizerFor(h.int64Base.meta.Unit)}
}

type int64HistoHandle struct {
	b   *int64Base
	set attr.Set
	dn  appstats.DurationNormalizer
}

func (h *int64HistoHandle) Record(ctx context.Context, v int64) { h.b.emit(ctx, h.set, v) }
func (h *int64HistoHandle) RecordDuration(ctx context.Context, v any) {
	f, ok := h.dn.NormalizeDuration(v)
	if !ok {
		return
	}
	// int64 histograms truncate toward zero.
	var iv int64
	if f >= 0 {
		iv = int64(f + 0.5)
	} else {
		iv = int64(f - 0.5)
	}
	h.b.emit(ctx, h.set, iv)
}
func (h *int64HistoHandle) With(attrs ...attr.KeyValue) appstats.Int64HistogramHandle {
	return &int64HistoHandle{b: h.b, set: h.set.With(attrs...), dn: h.dn}
}

// --- float64 instruments / handles ---

type float64Counter struct{ *float64Base }

func (c *float64Counter) Add(ctx context.Context, v float64, attrs ...attr.KeyValue) {
	c.emit(ctx, attr.NewSet(attrs...), v)
}
func (c *float64Counter) Handle(attrs ...attr.KeyValue) appstats.Float64CounterHandle {
	return &float64CounterHandle{b: c.float64Base, set: attr.NewSet(attrs...)}
}

type float64CounterHandle struct {
	b   *float64Base
	set attr.Set
}

func (h *float64CounterHandle) Add(ctx context.Context, v float64) { h.b.emit(ctx, h.set, v) }
func (h *float64CounterHandle) Inc(ctx context.Context)            { h.Add(ctx, 1) }
func (h *float64CounterHandle) With(attrs ...attr.KeyValue) appstats.Float64CounterHandle {
	return &float64CounterHandle{b: h.b, set: h.set.With(attrs...)}
}

type float64UpDown struct{ *float64Base }

func (c *float64UpDown) Add(ctx context.Context, v float64, attrs ...attr.KeyValue) {
	c.emit(ctx, attr.NewSet(attrs...), v)
}
func (c *float64UpDown) Handle(attrs ...attr.KeyValue) appstats.Float64UpDownCounterHandle {
	return &float64UDCWrap{b: c.float64Base, set: attr.NewSet(attrs...)}
}

type float64UDCWrap struct {
	b   *float64Base
	set attr.Set
}

func (h *float64UDCWrap) Add(ctx context.Context, v float64) { h.b.emit(ctx, h.set, v) }
func (h *float64UDCWrap) With(attrs ...attr.KeyValue) appstats.Float64UpDownCounterHandle {
	return &float64UDCWrap{b: h.b, set: h.set.With(attrs...)}
}

type float64Gauge struct{ *float64Base }

func (g *float64Gauge) Set(ctx context.Context, v float64, attrs ...attr.KeyValue) {
	g.emit(ctx, attr.NewSet(attrs...), v)
}
func (g *float64Gauge) Handle(attrs ...attr.KeyValue) appstats.Float64GaugeHandle {
	return &float64GaugeHandle{b: g.float64Base, set: attr.NewSet(attrs...)}
}

type float64GaugeHandle struct {
	b   *float64Base
	set attr.Set
}

func (h *float64GaugeHandle) Set(ctx context.Context, v float64) { h.b.emit(ctx, h.set, v) }
func (h *float64GaugeHandle) With(attrs ...attr.KeyValue) appstats.Float64GaugeHandle {
	return &float64GaugeHandle{b: h.b, set: h.set.With(attrs...)}
}

type float64Histo struct{ *float64Base }

func (h *float64Histo) Record(ctx context.Context, v float64, attrs ...attr.KeyValue) {
	h.emit(ctx, attr.NewSet(attrs...), v)
}
func (h *float64Histo) Handle(attrs ...attr.KeyValue) appstats.Float64HistogramHandle {
	return &float64HistoHandle{b: h.float64Base, set: attr.NewSet(attrs...), dn: durationNormalizerFor(h.float64Base.meta.Unit)}
}

type float64HistoHandle struct {
	b   *float64Base
	set attr.Set
	dn  appstats.DurationNormalizer
}

func (h *float64HistoHandle) Record(ctx context.Context, v float64) { h.b.emit(ctx, h.set, v) }
func (h *float64HistoHandle) RecordDuration(ctx context.Context, v any) {
	f, ok := h.dn.NormalizeDuration(v)
	if !ok {
		return
	}
	h.b.emit(ctx, h.set, f)
}
func (h *float64HistoHandle) With(attrs ...attr.KeyValue) appstats.Float64HistogramHandle {
	return &float64HistoHandle{b: h.b, set: h.set.With(attrs...), dn: h.dn}
}

func durationNormalizerFor(u appstats.Unit) appstats.DurationNormalizer {
	return appstats.DurationNormalizer{Unit: u, DefaultMultiplier: time.Nanosecond}
}

// --- string set ---

type stringSet struct{ *stringSetBase }

func (s *stringSet) Add(ctx context.Context, v string, attrs ...attr.KeyValue) {
	s.emit(ctx, attr.NewSet(attrs...), v)
}
func (s *stringSet) Handle(attrs ...attr.KeyValue) appstats.StringSetHandle {
	return &stringSetHandle{b: s.stringSetBase, set: attr.NewSet(attrs...)}
}

type stringSetHandle struct {
	b   *stringSetBase
	set attr.Set
}

func (h *stringSetHandle) Add(ctx context.Context, v string) { h.b.emit(ctx, h.set, v) }
func (h *stringSetHandle) With(attrs ...attr.KeyValue) appstats.StringSetHandle {
	return &stringSetHandle{b: h.b, set: h.set.With(attrs...)}
}

// --- observer (for callbacks) ---

type observer struct{ m *Meter }

func (o *observer) ObserveInt64(inst appstats.Int64Observable, v int64, attrs ...attr.KeyValue) {
	switch x := inst.(type) {
	case *int64Gauge:
		x.emit(context.Background(), attr.NewSet(attrs...), v)
	case *int64UpDown:
		x.emit(context.Background(), attr.NewSet(attrs...), v)
	}
	// noop observables are silently ignored.
}

func (o *observer) ObserveFloat64(inst appstats.Float64Observable, v float64, attrs ...attr.KeyValue) {
	switch x := inst.(type) {
	case *float64Gauge:
		x.emit(context.Background(), attr.NewSet(attrs...), v)
	case *float64UpDown:
		x.emit(context.Background(), attr.NewSet(attrs...), v)
	}
}

// --- callback reg ---

type callbackReg struct {
	cb     appstats.Callback
	active atomic.Bool
}

func (r *callbackReg) isActive() bool { return !r.active.Load() } // starts active (zero=false); treat false as active
func (r *callbackReg) Unregister() error {
	r.active.Store(true)
	return nil
}

type noopReg struct{}

func (noopReg) Unregister() error { return nil }

// --- noop implementations for disabled instruments ---

type noopInt64Counter struct{ name string; unit appstats.Unit; desc string }

func (n noopInt64Counter) Name() string                                         { return n.name }
func (n noopInt64Counter) Unit() appstats.Unit                                  { return n.unit }
func (n noopInt64Counter) Description() string                                  { return n.desc }
func (n noopInt64Counter) Add(context.Context, int64, ...attr.KeyValue)         {}
func (n noopInt64Counter) Handle(...attr.KeyValue) appstats.Int64CounterHandle  { return noopInt64CounterHandle{} }

type noopInt64CounterHandle struct{}

func (noopInt64CounterHandle) Add(context.Context, int64)                    {}
func (noopInt64CounterHandle) Inc(context.Context)                           {}
func (noopInt64CounterHandle) With(...attr.KeyValue) appstats.Int64CounterHandle {
	return noopInt64CounterHandle{}
}

type noopFloat64Counter struct{ name string; unit appstats.Unit; desc string }

func (n noopFloat64Counter) Name() string                                         { return n.name }
func (n noopFloat64Counter) Unit() appstats.Unit                                  { return n.unit }
func (n noopFloat64Counter) Description() string                                  { return n.desc }
func (n noopFloat64Counter) Add(context.Context, float64, ...attr.KeyValue)       {}
func (n noopFloat64Counter) Handle(...attr.KeyValue) appstats.Float64CounterHandle {
	return noopFloat64CounterHandle{}
}

type noopFloat64CounterHandle struct{}

func (noopFloat64CounterHandle) Add(context.Context, float64)                      {}
func (noopFloat64CounterHandle) Inc(context.Context)                               {}
func (noopFloat64CounterHandle) With(...attr.KeyValue) appstats.Float64CounterHandle {
	return noopFloat64CounterHandle{}
}

type noopInt64UpDown struct{ name string; unit appstats.Unit; desc string }

func (n noopInt64UpDown) Name() string                                        { return n.name }
func (n noopInt64UpDown) Unit() appstats.Unit                                 { return n.unit }
func (n noopInt64UpDown) Description() string                                 { return n.desc }
func (n noopInt64UpDown) Add(context.Context, int64, ...attr.KeyValue)        {}
func (n noopInt64UpDown) Handle(...attr.KeyValue) appstats.Int64UpDownCounterHandle {
	return noopInt64UDCWrap{}
}
func (noopInt64UpDown) observable()      {}
func (noopInt64UpDown) int64Observable() {}
func (noopFloat64UpDown) observable()    {}
func (noopFloat64UpDown) float64Observable() {}
func (noopInt64Gauge) observable()       {}
func (noopInt64Gauge) int64Observable()  {}
func (noopFloat64Gauge) observable()     {}
func (noopFloat64Gauge) float64Observable() {}

type noopInt64UDCWrap struct{}

func (noopInt64UDCWrap) Add(context.Context, int64)                         {}
func (noopInt64UDCWrap) With(...attr.KeyValue) appstats.Int64UpDownCounterHandle {
	return noopInt64UDCWrap{}
}

type noopFloat64UpDown struct{ name string; unit appstats.Unit; desc string }

func (n noopFloat64UpDown) Name() string                                          { return n.name }
func (n noopFloat64UpDown) Unit() appstats.Unit                                   { return n.unit }
func (n noopFloat64UpDown) Description() string                                   { return n.desc }
func (n noopFloat64UpDown) Add(context.Context, float64, ...attr.KeyValue)        {}
func (n noopFloat64UpDown) Handle(...attr.KeyValue) appstats.Float64UpDownCounterHandle {
	return noopFloat64UDCWrap{}
}
func (n noopFloat64UpDown) observable()       {}
func (n noopFloat64UpDown) float64Observable() {}

type noopFloat64UDCWrap struct{}

func (noopFloat64UDCWrap) Add(context.Context, float64)                       {}
func (noopFloat64UDCWrap) With(...attr.KeyValue) appstats.Float64UpDownCounterHandle {
	return noopFloat64UDCWrap{}
}

type noopInt64Gauge struct{ name string; unit appstats.Unit; desc string }

func (n noopInt64Gauge) Name() string                                        { return n.name }
func (n noopInt64Gauge) Unit() appstats.Unit                                 { return n.unit }
func (n noopInt64Gauge) Description() string                                 { return n.desc }
func (n noopInt64Gauge) Set(context.Context, int64, ...attr.KeyValue)        {}
func (n noopInt64Gauge) Handle(...attr.KeyValue) appstats.Int64GaugeHandle   { return noopInt64GaugeHandle{} }


type noopInt64GaugeHandle struct{}

func (noopInt64GaugeHandle) Set(context.Context, int64)                   {}
func (noopInt64GaugeHandle) With(...attr.KeyValue) appstats.Int64GaugeHandle {
	return noopInt64GaugeHandle{}
}

type noopFloat64Gauge struct{ name string; unit appstats.Unit; desc string }

func (n noopFloat64Gauge) Name() string                                       { return n.name }
func (n noopFloat64Gauge) Unit() appstats.Unit                                { return n.unit }
func (n noopFloat64Gauge) Description() string                                { return n.desc }
func (n noopFloat64Gauge) Set(context.Context, float64, ...attr.KeyValue)     {}
func (n noopFloat64Gauge) Handle(...attr.KeyValue) appstats.Float64GaugeHandle {
	return noopFloat64GaugeHandle{}
}


type noopFloat64GaugeHandle struct{}

func (noopFloat64GaugeHandle) Set(context.Context, float64)                 {}
func (noopFloat64GaugeHandle) With(...attr.KeyValue) appstats.Float64GaugeHandle {
	return noopFloat64GaugeHandle{}
}

type noopInt64Histo struct{ name string; unit appstats.Unit; desc string }

func (n noopInt64Histo) Name() string                                              { return n.name }
func (n noopInt64Histo) Unit() appstats.Unit                                       { return n.unit }
func (n noopInt64Histo) Description() string                                       { return n.desc }
func (n noopInt64Histo) Record(context.Context, int64, ...attr.KeyValue)           {}
func (n noopInt64Histo) Handle(...attr.KeyValue) appstats.Int64HistogramHandle     { return noopInt64HistoHandle{} }

type noopInt64HistoHandle struct{}

func (noopInt64HistoHandle) Record(context.Context, int64)                  {}
func (noopInt64HistoHandle) RecordDuration(context.Context, any)            {}
func (noopInt64HistoHandle) With(...attr.KeyValue) appstats.Int64HistogramHandle {
	return noopInt64HistoHandle{}
}

type noopFloat64Histo struct{ name string; unit appstats.Unit; desc string }

func (n noopFloat64Histo) Name() string                                              { return n.name }
func (n noopFloat64Histo) Unit() appstats.Unit                                       { return n.unit }
func (n noopFloat64Histo) Description() string                                       { return n.desc }
func (n noopFloat64Histo) Record(context.Context, float64, ...attr.KeyValue)         {}
func (n noopFloat64Histo) Handle(...attr.KeyValue) appstats.Float64HistogramHandle   { return noopFloat64HistoHandle{} }

type noopFloat64HistoHandle struct{}

func (noopFloat64HistoHandle) Record(context.Context, float64)              {}
func (noopFloat64HistoHandle) RecordDuration(context.Context, any)          {}
func (noopFloat64HistoHandle) With(...attr.KeyValue) appstats.Float64HistogramHandle {
	return noopFloat64HistoHandle{}
}

type noopStringSet struct{ name string; unit appstats.Unit; desc string }

func (n noopStringSet) Name() string                                       { return n.name }
func (n noopStringSet) Unit() appstats.Unit                                { return n.unit }
func (n noopStringSet) Description() string                                { return n.desc }
func (n noopStringSet) Add(context.Context, string, ...attr.KeyValue)      {}
func (n noopStringSet) Handle(...attr.KeyValue) appstats.StringSetHandle   { return noopStringSetHandle{} }

type noopStringSetHandle struct{}

func (noopStringSetHandle) Add(context.Context, string)                  {}
func (noopStringSetHandle) With(...attr.KeyValue) appstats.StringSetHandle {
	return noopStringSetHandle{}
}

// Compile-time interface satisfaction checks (best-effort).
var (
	_ appstats.Meter               = (*Meter)(nil)
	_ appstats.Int64Counter        = (*int64Counter)(nil)
	_ appstats.Float64Counter      = (*float64Counter)(nil)
	_ appstats.Int64UpDownCounter  = (*int64UpDown)(nil)
	_ appstats.Float64UpDownCounter= (*float64UpDown)(nil)
	_ appstats.Int64Gauge          = (*int64Gauge)(nil)
	_ appstats.Float64Gauge        = (*float64Gauge)(nil)
	_ appstats.Int64Histogram      = (*int64Histo)(nil)
	_ appstats.Float64Histogram    = (*float64Histo)(nil)
	_ appstats.StringSet           = (*stringSet)(nil)
	_ appstats.Int64Observable     = (*int64Gauge)(nil)
	_ appstats.Float64Observable   = (*float64Gauge)(nil)
)

// Ensure unused import diagnostics don't trigger (time is used via durationNormalizerFor).
var _ = time.Nanosecond
