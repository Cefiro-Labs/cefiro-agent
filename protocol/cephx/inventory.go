// Package cephx defines the secret-free inventory used to review a key transition.
package cephx

type Entity struct {
	Name           string `json:"name"`
	KeyType        string `json:"key_type"`
	PendingKeyType string `json:"pending_key_type"`
}

type Inventory struct {
	HealthStatus string   `json:"health_status,omitempty"`
	HealthChecks []string `json:"health_checks,omitempty"`
	// MutedHealthChecks are the raised HEALTH_WARN checks that Ceph reports
	// muted and leaves out of HealthStatus. A muted HEALTH_ERR is not listed.
	MutedHealthChecks []string `json:"muted_health_checks,omitempty"`
	Entities          []Entity `json:"entities"`
	InsecureCodes     []string `json:"insecure_codes"`
	MutedCodes        []string `json:"muted_codes"`
}
