// Package logz provides a Meter that logs every observation via
// log/slog. It is intended for local development and tests; it is NOT
// recommended for hot production paths.
package logz

import (
	"context"
	"io"
	"log/slog"

	appstats "github.com/joeycumines/go-appstats/v2"
	"github.com/joeycumines/go-appstats/v2/attr"
	"github.com/joeycumines/go-appstats/v2/internal/kernel"
)

// Option configures the logz meter.
type Option func(*config)

type config struct {
	logger *slog.Logger
	level  slog.Level
	nameFunc appstats.NameFunc
}

// WithLogger sets the slog.Logger used for emission. Defaults to
// slog.Default().
func WithLogger(l *slog.Logger) Option { return func(c *config) { c.logger = l } }

// WithLevel sets the log level (default slog.LevelDebug).
func WithLevel(l slog.Level) Option { return func(c *config) { c.level = l } }

// WithNameFunc sets a custom NameFunc.
func WithNameFunc(nf appstats.NameFunc) Option { return func(c *config) { c.nameFunc = nf } }

// New returns a Meter that logs every observation to a slog logger.
func New(opts ...Option) appstats.Meter {
	cfg := &config{logger: slog.Default(), level: slog.LevelDebug}
	for _, o := range opts {
		o(cfg)
	}
	mc := appstats.MeterConfig{NameFunc: cfg.nameFunc}
	return &logzMeter{Meter: kernel.NewMeter(&sink{logger: cfg.logger, level: cfg.level}, mc)}
}

type logzMeter struct{ *kernel.Meter }

var _ io.Closer = (*logzMeter)(nil)

type sink struct {
	logger *slog.Logger
	level  slog.Level
}

func (s *sink) Receive(_ context.Context, meta *kernel.Meta, op kernel.Op, v kernel.Value) {
	attrs := make([]any, 0, 4+meta.Attrs.Len()*2)
	attrs = append(attrs,
		slog.String("unit", string(meta.Unit)),
		slog.String("kind", meta.Kind.String()),
		slog.String("op", op.String()),
	)
	switch op {
	case kernel.OpAdd, kernel.OpSet, kernel.OpRecord:
		if v.F != 0 {
			attrs = append(attrs, slog.Float64("value", v.F))
		} else {
			attrs = append(attrs, slog.Int64("value", v.I))
		}
	case kernel.OpAddString:
		attrs = append(attrs, slog.String("value", v.S))
	}
	for kv := range meta.Attrs.All() {
		attrs = append(attrs, slog.Any(string(kv.Key), slogValue(kv.Value)))
	}
	s.logger.Log(context.Background(), s.level, meta.Name, attrs...)
}

func (s *sink) Flush() error { return nil }
func (s *sink) Close() error { return nil }

func slogValue(v attr.Value) any {
	switch v.Kind() {
	case attr.KindString:
		return v.AsString()
	case attr.KindBool:
		return v.AsBool()
	case attr.KindInt64:
		return v.AsInt64()
	case attr.KindFloat64:
		return v.AsFloat64()
	}
	return nil
}
