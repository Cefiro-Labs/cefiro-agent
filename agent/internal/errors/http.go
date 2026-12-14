package errors

import (
	"fmt"
	"time"
)

// HTTPStatusError retains the protocol status without retaining a response body,
// URL credentials or provider details in diagnostics.
type HTTPStatusError struct {
	StatusCode int
	RetryAt    time.Time
}

func (e *HTTPStatusError) Error() string { return fmt.Sprintf("HTTP status %d", e.StatusCode) }
