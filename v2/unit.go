package appstats

// Unit identifies the unit of a metric, following the UCUM-style convention
// used by OpenTelemetry. The zero value (Unit("")) means "dimensionless".
//
// Well-known units are provided as constants; users may define their own.
type Unit string

// Well-known units.
const (
	UnitDimensionless Unit = ""
	UnitBytes         Unit = "By"
	UnitMilliseconds  Unit = "ms"
	UnitSeconds       Unit = "s"
	UnitMicroseconds  Unit = "us"
	UnitNanoseconds   Unit = "ns"
	UnitPercent       Unit = "%"
	UnitPerSecond     Unit = "{}/s"
	UnitRequests      Unit = "{requests}"
	UnitConnections   Unit = "{connections}"
)

// String returns the UCUM string of the unit.
func (u Unit) String() string { return string(u) }
