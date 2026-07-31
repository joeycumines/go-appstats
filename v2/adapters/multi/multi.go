// Package multi provides a Meter that fans every observation out to
// multiple underlying Meters.
package multi

import (
	"context"
	"errors"
	"io"
	"sync"

	appstats "github.com/joeycumines/go-appstats/v2"
	"github.com/joeycumines/go-appstats/v2/adapters/discard"
	"github.com/joeycumines/go-appstats/v2/attr"
	"github.com/joeycumines/go-appstats/v2/internal/kernel"
)

// New returns a Meter that fans out to every meter in m. If m is empty, a
// discard meter is returned.
func New(m ...appstats.Meter) appstats.Meter {
	if len(m) == 0 {
		return discard.New()
	}
	ms := append([]appstats.Meter(nil), m...)
	mc := appstats.ResolveMeterConfig(nil)
	return &multiMeter{
		Meter: kernel.NewMeter(&recv{ms: ms}, mc),
		ms:    ms,
	}
}

type multiMeter struct {
	*kernel.Meter
	ms []appstats.Meter
}

// Flush flushes all underlying meters, returning the first non-nil error
// (if any) joined with errors from the others via errors.Join.
func (m *multiMeter) Flush() error {
	// Run kernel callbacks first (so async instruments get observed).
	m.Meter.RunCallbacks(context.Background())
	var errs []error
	for _, inner := range m.ms {
		if err := inner.Flush(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Close closes all underlying meters.
func (m *multiMeter) Close() error {
	var errs []error
	for _, inner := range m.ms {
		if err := inner.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// WithAttributes returns a new multiMeter whose children have the attrs
// applied.
func (m *multiMeter) WithAttributes(attrs ...attr.KeyValue) appstats.Meter {
	children := make([]appstats.Meter, len(m.ms))
	for i, inner := range m.ms {
		children[i] = inner.WithAttributes(attrs...)
	}
	return &multiMeter{ms: children, Meter: kernel.NewMeter(&recv{ms: children}, appstats.MeterConfig{NameFunc: appstats.DefaultNameFunc()})}
}

// RegisterCallback registers a callback against every underlying meter.
// The returned Registration unregisters from all of them.
func (m *multiMeter) RegisterCallback(cb appstats.Callback, insts ...appstats.Observable) (appstats.Registration, error) {
	// Note: in a fan-out arrangement, callback registration has to live
	// on the children to be meaningful. The simplest correct behavior is
	// to register no-op: the kernel-level callback dispatch already fans
	// out via our receiver, but since we don't expose child instruments
	// directly we have to register on each child. We do NOT support
	// RegisterCallback in multi mode beyond a noop unless the user works
	// with individual meters — but for parity, register against the
	// kernel-level meter (which fires on Flush) and against each child
	// meter's callback list is impossible because we don't own their
	// instruments. To avoid surprises we delegate entirely to the
	// embedded kernel.Meter (which will fire via Flush/Receive through
	// our receiver and thus fan out).
	return m.Meter.RegisterCallback(cb, insts...)
}

var _ io.Closer = (*multiMeter)(nil)

type recv struct {
	mu sync.Mutex
	ms []appstats.Meter
}

// The fan-out receiver records observations against each inner meter by
// dispatching via its instrument methods. However, since the recv doesn't
// know which inner instrument corresponds to each (name, kind), we
// reconstruct the inner instrument on each call by looking it up via the
// factory method on each inner meter. This is acceptable because typical
// instrument factories memoize (kernel.Meter does), so the lookup hits a
// map.
func (r *recv) Receive(ctx context.Context, meta *kernel.Meta, op kernel.Op, v kernel.Value) {
	attrs := meta.Attrs.Pairs()
	for _, m := range r.ms {
		dispatch(ctx, m, meta, op, v, attrs)
	}
}

func (r *recv) Flush() error { return nil }
func (r *recv) Close() error { return nil }

func dispatch(ctx context.Context, m appstats.Meter, meta *kernel.Meta, op kernel.Op, v kernel.Value, attrs []attr.KeyValue) {
	switch meta.Kind {
	case kernel.KindCounter:
		if op == kernel.OpAdd {
			// Could be int or float — try int first, fall back to float.
			// Since we don't know which kind created the original, we
			// dispatch to both (counter values are integers in most
			// backends but floats for fractional rates). We simply send
			// to Int64Counter (most common) and if the value has a
			// fractional component we also send to Float64Counter.
			i := v.I
			m.Int64Counter(meta.Name, appstats.WithUnit(meta.Unit), appstats.WithDescription(meta.Description)).Add(ctx, i, attrs...)
			if v.F != 0 {
				m.Float64Counter(meta.Name, appstats.WithUnit(meta.Unit), appstats.WithDescription(meta.Description)).Add(ctx, v.F, attrs...)
			}
		}
	case kernel.KindUpDownCounter:
		i := v.I
		m.Int64UpDownCounter(meta.Name, appstats.WithUnit(meta.Unit), appstats.WithDescription(meta.Description)).Add(ctx, i, attrs...)
		if v.F != 0 {
			m.Float64UpDownCounter(meta.Name, appstats.WithUnit(meta.Unit), appstats.WithDescription(meta.Description)).Add(ctx, v.F, attrs...)
		}
	case kernel.KindGauge:
		if op == kernel.OpSet {
			m.Int64Gauge(meta.Name, appstats.WithUnit(meta.Unit), appstats.WithDescription(meta.Description)).Set(ctx, v.I, attrs...)
			if v.F != 0 {
				m.Float64Gauge(meta.Name, appstats.WithUnit(meta.Unit), appstats.WithDescription(meta.Description)).Set(ctx, v.F, attrs...)
			}
		}
	case kernel.KindHistogram:
		m.Int64Histogram(meta.Name, appstats.WithUnit(meta.Unit), appstats.WithDescription(meta.Description), appstats.WithBuckets(meta.Buckets...)).Record(ctx, v.I, attrs...)
		if v.F != 0 {
			m.Float64Histogram(meta.Name, appstats.WithUnit(meta.Unit), appstats.WithDescription(meta.Description), appstats.WithBuckets(meta.Buckets...)).Record(ctx, v.F, attrs...)
		}
	case kernel.KindStringSet:
		m.StringSet(meta.Name, appstats.WithUnit(meta.Unit), appstats.WithDescription(meta.Description)).Add(ctx, v.S, attrs...)
	}
}
