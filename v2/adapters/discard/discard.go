// Package discard provides a noop Meter that drops all observations. It
// is always safe to construct and use, and is the natural default when a
// real exporter has not been configured.
package discard

import (
	"context"
	"io"

	appstats "github.com/joeycumines/go-appstats/v2"
	"github.com/joeycumines/go-appstats/v2/internal/kernel"
)

type receiver struct{}

func (receiver) Receive(context.Context, *kernel.Meta, kernel.Op, kernel.Value) {}
func (receiver) Flush() error                                                   { return nil }
func (receiver) Close() error                                                   { return nil }

var _ kernel.Receiver = receiver{}

type discardMeter struct{ *kernel.Meter }

// New returns a Meter that discards every observation.
func New(opts ...appstats.Option) appstats.Meter {
	mc := appstats.ResolveMeterConfig(opts)
	return &discardMeter{Meter: kernel.NewMeter(receiver{}, mc)}
}

// Ensure io.Closer is satisfied (kernel.Meter provides it, but make it explicit).
var _ io.Closer = (*discardMeter)(nil)
