package reporting

import (
	"time"
)

// reportingRuntime holds the service's settle and handshake waits, fixed at
// construction.
type reportingRuntime struct {
	settleDelay      time.Duration
	handshakeTimeout time.Duration
}

func defaultReportingRuntime() reportingRuntime {
	return reportingRuntime{
		settleDelay:      500 * time.Millisecond,
		handshakeTimeout: 45 * time.Second,
	}
}
