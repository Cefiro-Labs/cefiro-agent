package resourcepolicy

// ManifestTarget identifies an object a write names. Callers use it to
// recognise objects that have dedicated management APIs.
type ManifestTarget struct {
	Group, Kind, Namespace, Name string
}
