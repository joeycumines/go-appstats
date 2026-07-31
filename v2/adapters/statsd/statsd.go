// Package statsd provides a v2 Meter that emits observations to a StatsD
// client. It supports the same wire format as the v1
// github.com/alexcesaro/statsd client (and the joeycumines fork), plus
// DogStatsD (`#k:v,k2:v2`) and InfluxDB line-protocol
// (`bucket,k=v,k2=v2`) tag styles via options.
package statsd

import (
	"context"
	"fmt"
	"io"
	"sync"
	"time"

	appstats "github.com/joeycumines/go-appstats/v2"
	"github.com/joeycumines/go-appstats/v2/attr"
	"github.com/joeycumines/go-appstats/v2/internal/kernel"
)

// Client matches the StatsD client interface used by v1
// (appstats.StatsDClient), plus optional extensions. Users may supply any
// concrete implementation that satisfies these methods.
type Client interface {
	Close()
	Flush()
	Count(bucket string, n interface{})
	Increment(bucket string)
	Gauge(bucket string, value interface{})
	Histogram(bucket string, value interface{})
	Timing(bucket string, value interface{})
	Unique(bucket string, value string)
}

// TagStyle selects how tags are rendered on the wire.
type TagStyle uint8

const (
	// TagStyleNone emits no tags (bare bucket name).
	TagStyleNone TagStyle = iota
	// TagStyleInflux renders tags as `bucket,key=value,key2=value2`
	// (v1 default; matches InfluxDB line protocol).
	TagStyleInflux
	// TagStyleDatadog renders tags as `bucket|#key:value,key2:value2`
	// (DogStatsD).
	TagStyleDatadog
)

// Option configures the StatsD meter.
type Option func(*config)

type config struct {
	client  Client
	tagStyle TagStyle
	nameFunc appstats.NameFunc
	sanitize bool
	// timingUnit controls the unit of the value passed to Client.Timing.
	// Defaults to milliseconds (Client.Timing units per the alexcesaro
	// client).
	timingMultiplier time.Duration
	defaultAttrs     attr.Set
	labelers         []appstats.Labeler
}

// WithClient supplies the StatsD client. If nil, a noop client is used.
func WithClient(c Client) Option { return func(cfg *config) { cfg.client = c } }

// WithTagStyle selects the tag serialization style. Defaults to
// TagStyleInflux (v1 compatible).
func WithTagStyle(s TagStyle) Option { return func(cfg *config) { cfg.tagStyle = s } }

// WithNameFunc overrides the NameFunc.
func WithNameFunc(nf appstats.NameFunc) Option {
	return func(cfg *config) { cfg.nameFunc = nf }
}

// WithSanitize enables v1-compatible key sanitization (Datadog rules)
// via appstats.SanitizeDatadog. When enabled, bucket names and tag
// keys/values are sanitized before serialization.
func WithSanitize(on bool) Option { return func(cfg *config) { cfg.sanitize = on } }

// WithTimingUnit sets the duration unit passed to Client.Timing. Defaults
// to time.Millisecond (the alexcesaro/statsd convention).
func WithTimingUnit(u time.Duration) Option {
	return func(cfg *config) { cfg.timingMultiplier = u }
}

// WithDefaultAttributes sets default attributes on the meter.
func WithDefaultAttributes(attrs ...attr.KeyValue) Option {
	return func(cfg *config) { cfg.defaultAttrs = attr.Merge(cfg.defaultAttrs, attr.NewSet(attrs...)) }
}

// WithLabelers adds dynamic labelers.
func WithLabelers(l ...appstats.Labeler) Option {
	return func(cfg *config) { cfg.labelers = append(cfg.labelers, l...) }
}

// New returns a v2 Meter backed by a StatsD client.
func New(opts ...Option) appstats.Meter {
	cfg := &config{
		tagStyle:         TagStyleInflux,
		sanitize:         false,
		timingMultiplier: time.Millisecond,
	}
	for _, o := range opts {
		o(cfg)
	}
	if cfg.client == nil {
		cfg.client = noopClient{}
	}
	kv := cfg.defaultAttrs
	nf := cfg.nameFunc
	if nf == nil {
		// Default: render bucket+tags according to tag style and
		// optional sanitization, with ok=false on empty bucket.
		nf = bucketKeyFunc(cfg.tagStyle, cfg.sanitize)
	}
	mc := appstats.MeterConfig{
		DefaultAttrs: kv,
		Labelers:     cfg.labelers,
		NameFunc:     nf,
	}
	s := &statsdSink{client: cfg.client, timingUnit: cfg.timingMultiplier}
	return &statsdMeter{Meter: kernel.NewMeter(s, mc), sink: s}
}

type statsdMeter struct {
	*kernel.Meter
	sink *statsdSink
}

var _ io.Closer = (*statsdMeter)(nil)

// statsdSink is a kernel.Receiver.
type statsdSink struct {
	mu         sync.Mutex
	client     Client
	timingUnit time.Duration
}

func (s *statsdSink) Receive(_ context.Context, meta *kernel.Meta, op kernel.Op, v kernel.Value) {
	// For StatsD the "name" returned by the NameFunc is already the
	// fully-rendered "bucket,tag=v" or "bucket|#tag:v" string that must
	// be passed to the client. We use meta.Name directly and ignore
	// meta.Attrs (they're already encoded into the name by bucketKeyFunc).
	bucket := meta.Name
	if bucket == "" {
		return
	}
	s.mu.Lock()
	client := s.client
	tu := s.timingUnit
	s.mu.Unlock()
	switch meta.Kind {
	case kernel.KindCounter:
		if v.I == 1 && v.F == 0 {
			client.Increment(bucket)
		} else if v.F != 0 {
			client.Count(bucket, v.F)
		} else {
			client.Count(bucket, v.I)
		}
	case kernel.KindUpDownCounter:
		// StatsD has no native updowncounter; emit as gauge.
		if v.F != 0 {
			client.Gauge(bucket, v.F)
		} else {
			client.Gauge(bucket, v.I)
		}
	case kernel.KindGauge:
		if v.F != 0 {
			client.Gauge(bucket, v.F)
		} else {
			client.Gauge(bucket, v.I)
		}
	case kernel.KindHistogram:
		// Map histogram to StatsD histogram; timing values (when unit is
		// a duration unit) go to Timing.
		if meta.Unit == appstats.UnitMilliseconds || meta.Unit == appstats.UnitSeconds ||
			meta.Unit == appstats.UnitMicroseconds || meta.Unit == appstats.UnitNanoseconds {
			d := normalizeTiming(v, meta.Unit, tu)
			client.Timing(bucket, d)
		} else {
			if v.F != 0 {
				client.Histogram(bucket, v.F)
			} else {
				client.Histogram(bucket, v.I)
			}
		}
	case kernel.KindStringSet:
		client.Unique(bucket, appstats.QuoteString(v.S))
	}
}

func normalizeTiming(v kernel.Value, unit appstats.Unit, target time.Duration) int64 {
	// Convert to a duration first (in nanoseconds), then convert to
	// target units, truncating.
	var ns float64
	if v.F != 0 {
		ns = v.F
	} else {
		ns = float64(v.I)
	}
	var nanos float64
	switch unit {
	case appstats.UnitSeconds:
		nanos = ns * float64(time.Second)
	case appstats.UnitMilliseconds:
		nanos = ns * float64(time.Millisecond)
	case appstats.UnitMicroseconds:
		nanos = ns * float64(time.Microsecond)
	case appstats.UnitNanoseconds, appstats.UnitDimensionless:
		nanos = ns
	default:
		// Unknown unit → treat value as already in target units.
		return v.I
	}
	if target <= 0 {
		target = time.Millisecond
	}
	return int64(nanos / float64(target))
}

func (s *statsdSink) Flush() error {
	s.mu.Lock()
	c := s.client
	s.mu.Unlock()
	c.Flush()
	return nil
}

func (s *statsdSink) Close() error {
	s.mu.Lock()
	c := s.client
	s.mu.Unlock()
	c.Close()
	return nil
}

type noopClient struct{}

func (noopClient) Close()                                  {}
func (noopClient) Flush()                                  {}
func (noopClient) Count(string, interface{})               {}
func (noopClient) Increment(string)                        {}
func (noopClient) Gauge(string, interface{})               {}
func (noopClient) Histogram(string, interface{})           {}
func (noopClient) Timing(string, interface{})              {}
func (noopClient) Unique(string, string)                   {}

// bucketKeyFunc returns a NameFunc that renders the bucket+attrs using
// the chosen tag style.
func bucketKeyFunc(style TagStyle, sanitize bool) appstats.NameFunc {
	san := func(s string) string { return s }
	if sanitize {
		san = appstats.SanitizeDatadog
	}
	return func(name string, attrs attr.Set) (string, attr.Set, bool) {
		bucket := san(name)
		if bucket == "" {
			return "", attr.Set{}, false
		}
		// Collect tags in stable (sorted-by-key) order, mirroring v1.
		var tags []tagPair
		for kv := range attrs.Sorted() {
			k := san(string(kv.Key))
			if k == "" {
				continue
			}
			vs := tagValueString(kv.Value)
			v := san(vs)
			if v == "" {
				continue
			}
			tags = append(tags, tagPair{k: k, v: v})
		}
		switch style {
		case TagStyleNone:
			return bucket, attr.Set{}, true
		case TagStyleDatadog:
			if len(tags) == 0 {
				return bucket, attr.Set{}, true
			}
			out := bucket + "|#"
			for i, t := range tags {
				if i > 0 {
					out += ","
				}
				out += t.k + ":" + t.v
			}
			return out, attr.Set{}, true
		case TagStyleInflux:
			fallthrough
		default:
			if len(tags) == 0 {
				return bucket, attr.Set{}, true
			}
			out := bucket
			for _, t := range tags {
				out += "," + t.k + "=" + t.v
			}
			return out, attr.Set{}, true
		}
	}
}

type tagPair struct{ k, v string }

func tagValueString(v attr.Value) string {
	switch v.Kind() {
	case attr.KindString:
		return v.AsString()
	case attr.KindBool:
		if v.AsBool() {
			return "true"
		}
		return "false"
	case attr.KindInt64:
		return fmt.Sprint(v.AsInt64())
	case attr.KindFloat64:
		return fmt.Sprint(v.AsFloat64())
	}
	return ""
}
