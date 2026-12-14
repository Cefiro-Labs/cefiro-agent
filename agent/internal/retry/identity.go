package retry

import (
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/status"
	"time"
)

// IdentityConflictDelay is shared by initial admission and stream recovery.
// Old peers retain the conservative fallback; bounded hints avoid hot loops.
func IdentityConflictDelay(err error) time.Duration {
	delay := 5 * time.Minute
	for _, detail := range status.Convert(err).Details() {
		if hint, ok := detail.(*errdetails.RetryInfo); ok && hint.RetryDelay != nil && hint.RetryDelay.CheckValid() == nil {
			if d := hint.RetryDelay.AsDuration(); d > 0 {
				delay = max(time.Second, min(d, 5*time.Minute))
			}
		}
	}
	return delay
}
