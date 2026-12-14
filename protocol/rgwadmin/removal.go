package rgwadmin

// Removal verdicts: what the settle read says became of a bucket removal (docs/specs/object-buckets.md, D4).
const (
	// RemovalUnknown: no settle read, or a read that cannot tell. The reservation stays pending.
	RemovalUnknown = "unknown"
	// RemovalRemoved: the bucket, or that instance of it, is gone.
	RemovalRemoved = "removed"
	// RemovalPurging: the gateway did not answer, and the bucket holds less than before; it goes on removing.
	RemovalPurging = "purging"
	// RemovalStopped: the gateway answered an error part-way; the bucket holds less than before.
	RemovalStopped = "stopped"
	// RemovalKept: the gateway answered an error and the bucket holds as much as before.
	RemovalKept = "kept"
)

// RemovalVerdict judges a removal whose outcome the gateway did not give from the guard read (before) and the settle
// read (after). It never says removed while the same bucket instance is still there.
func RemovalVerdict(before *BucketStats, after *RemovalRead) string {
	if after == nil {
		return RemovalUnknown
	}
	if !after.Present || !after.SameInstance {
		return RemovalRemoved
	}
	fewer := before != nil && (after.Objects < before.Objects || after.SizeActualBytes < before.SizeActualBytes)
	switch {
	case after.Answered && fewer:
		return RemovalStopped
	case after.Answered:
		return RemovalKept
	case fewer:
		return RemovalPurging
	}
	return RemovalUnknown
}
