package rgwadmin

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
)

// ByteLimit is a rate limit in bytes per minute, up to 2^62. It travels as a decimal string because a JSON number
// above 2^53 loses digits in a browser; it decodes a number as well, for an agent that still sends one.
type ByteLimit int64

// MarshalJSON writes the limit as a decimal string.
func (b ByteLimit) MarshalJSON() ([]byte, error) {
	return json.Marshal(strconv.FormatInt(int64(b), 10))
}

// UnmarshalJSON reads a decimal string or a number.
func (b *ByteLimit) UnmarshalJSON(d []byte) error {
	d = bytes.TrimSpace(d)
	if len(d) > 1 && d[0] == '"' {
		var text string
		if err := json.Unmarshal(d, &text); err != nil {
			return err
		}
		d = []byte(text)
	}
	n, err := strconv.ParseInt(string(d), 10, 64)
	if err != nil {
		return fmt.Errorf("a byte limit is a whole number: %w", err)
	}
	*b = ByteLimit(n)
	return nil
}

// Quota is one scope's quota.
type Quota struct {
	Enabled    bool  `json:"enabled"`
	MaxSize    int64 `json:"max_size"`    // bytes, -1 no limit
	MaxObjects int64 `json:"max_objects"` // -1 no limit
	// Decimal equivalents set on HTTP responses. Agents send the original integer fields.
	MaxSizeExact    string `json:"max_size_exact,omitempty"`
	MaxObjectsExact string `json:"max_objects_exact,omitempty"`
}

// WithExactLimits adds lossless browser values while retaining the existing JSON number fields.
func (q Quota) WithExactLimits() Quota {
	q.MaxSizeExact = strconv.FormatInt(q.MaxSize, 10)
	q.MaxObjectsExact = strconv.FormatInt(q.MaxObjects, 10)
	return q
}

// Quotas is the user's and the per-bucket default quota.
type Quotas struct {
	User   Quota `json:"user_quota"`
	Bucket Quota `json:"bucket_quota"`
}

// Key is an S3 key without its secret.
type Key struct {
	User      string `json:"user"`
	AccessKey string `json:"access_key"`
}

// SwiftKey is a Swift key without its secret.
type SwiftKey struct {
	User string `json:"user"` // "<uid>:<subuser>"
}

// Subuser is a Swift subuser.
type Subuser struct {
	ID     string `json:"id"`     // "<uid>:<subuser>"
	Access string `json:"access"` // read | write | readwrite | full | none
}

// Cap is a capability of a user; read-only for Cefiro.
type Cap struct {
	Type string `json:"type"`
	Perm string `json:"perm"`
}

// UserSummary is one row of the user list.
type UserSummary struct {
	UserID      string `json:"user_id"`
	DisplayName string `json:"display_name"`
	Email       string `json:"email"`
	Suspended   bool   `json:"suspended"`
	MaxBuckets  int    `json:"max_buckets"`
	System      bool   `json:"system"`
	Admin       bool   `json:"admin"`
	Keys        int    `json:"keys"`
	SwiftKeys   int    `json:"swift_keys"`
	Subusers    int    `json:"subusers"`
	Caps        int    `json:"caps"`
}

// UserList is the answer of rgw_user_list.
type UserList struct {
	Users     []UserSummary `json:"users"`
	Total     int           `json:"total"`
	Truncated bool          `json:"truncated"`
	Unread    []string      `json:"unread"`
}

// UserDetail is one user without any secret.
type UserDetail struct {
	UserID      string     `json:"user_id"`
	DisplayName string     `json:"display_name"`
	Email       string     `json:"email"`
	Suspended   bool       `json:"suspended"`
	MaxBuckets  int        `json:"max_buckets"`
	System      bool       `json:"system"`
	Admin       bool       `json:"admin"`
	OpMask      string     `json:"op_mask"`
	Keys        []Key      `json:"keys"`
	SwiftKeys   []SwiftKey `json:"swift_keys"`
	Subusers    []Subuser  `json:"subusers"`
	Caps        []Cap      `json:"caps"`
	UserQuota   Quota      `json:"user_quota"`
	BucketQuota Quota      `json:"bucket_quota"`
}

// Secret is the one credential a show-once operation created.
type Secret struct {
	Kind      string `json:"kind"` // s3 | swift
	User      string `json:"user"` // uid, or "<uid>:<subuser>" for swift
	AccessKey string `json:"access_key,omitempty"`
	SecretKey string `json:"secret_key"`
}

// BucketStats is the answer of rgw_bucket_stats: the usage of one bucket and its size quota, projected field by
// field from the gateway's answer (docs/specs/rgw-admin-operations.md).
type BucketStats struct {
	Bucket          string `json:"bucket"`
	Owner           string `json:"owner"`
	SizeBytes       int64  `json:"size_bytes"`        // rgw.main size
	SizeActualBytes int64  `json:"size_actual_bytes"` // rgw.main size_actual, what RGW counts against a quota
	Objects         int64  `json:"objects"`
	Quota           Quota  `json:"quota"`
}

// BucketTrafficHour is one hour of a bucket's traffic, summed over every category of the usage log.
type BucketTrafficHour struct {
	Start         string `json:"start"` // RFC 3339 UTC, the top of the hour
	Ops           int64  `json:"ops"`
	SuccessfulOps int64  `json:"successful_ops"`
	BytesSent     int64  `json:"bytes_sent"`
	BytesReceived int64  `json:"bytes_received"`
}

// BucketTrafficTotals is the four figures summed over the window.
type BucketTrafficTotals struct {
	Ops           int64 `json:"ops"`
	SuccessfulOps int64 `json:"successful_ops"`
	BytesSent     int64 `json:"bytes_sent"`
	BytesReceived int64 `json:"bytes_received"`
}

// BucketTraffic is the answer of rgw_bucket_traffic: the requests and bytes in and out of one bucket over the last
// 24 hours, hour by hour, read from the gateway's usage log and projected field by field. Hours holds 24 entries in
// time order (docs/specs/rgw-admin-operations.md).
type BucketTraffic struct {
	Bucket string              `json:"bucket"`
	Start  string              `json:"start"` // RFC 3339 UTC
	End    string              `json:"end"`   // RFC 3339 UTC
	Hours  []BucketTrafficHour `json:"hours"`
	Totals BucketTrafficTotals `json:"totals"`
}

// BucketList is the answer of rgw_bucket_list: the guard read of the first 200 names under the prefix, sorted, the
// names under the prefix (total), whether more matched or the store holds more names than one list reads
// (truncated), and the names whose read failed (unread) (docs/specs/object-buckets.md, criterion 6).
type BucketList struct {
	Buckets   []BucketStats `json:"buckets"`
	Total     int           `json:"total"`
	Truncated bool          `json:"truncated"`
	Unread    []string      `json:"unread"`
}

// RateLimit is a bucket's rate limit per gateway and per minute, 0 being no limit (docs/specs/object-buckets.md, D7).
type RateLimit struct {
	Enabled       bool  `json:"enabled"`
	MaxReadOps    int64 `json:"max_read_ops"`
	MaxWriteOps   int64 `json:"max_write_ops"`
	MaxReadBytes  int64 `json:"max_read_bytes"`
	MaxWriteBytes int64 `json:"max_write_bytes"`
}

// RateLimitView is a RateLimit as the browser reads it: the byte limits are decimal strings. RateLimit itself is
// what the agent sends the API, so its numbers stay numbers and an API older than the string form still decodes
// the result of a newer agent.
type RateLimitView struct {
	Enabled       bool      `json:"enabled"`
	MaxReadOps    int64     `json:"max_read_ops"`
	MaxWriteOps   int64     `json:"max_write_ops"`
	MaxReadBytes  ByteLimit `json:"max_read_bytes" swaggertype:"string"`
	MaxWriteBytes ByteLimit `json:"max_write_bytes" swaggertype:"string"`
}

// View is the limit as the browser reads it.
func (r RateLimit) View() *RateLimitView {
	return &RateLimitView{Enabled: r.Enabled, MaxReadOps: r.MaxReadOps, MaxWriteOps: r.MaxWriteOps,
		MaxReadBytes: ByteLimit(r.MaxReadBytes), MaxWriteBytes: ByteLimit(r.MaxWriteBytes)}
}

// Bounds of the bucket list (docs/specs/object-buckets.md, criterion 6).
const (
	BucketListNames = 10_000 // names read at most, ten pages of 1,000
	BucketListReads = 200    // guard reads at most
)

// Result is the json_output of every rgw_* operation.
type Result struct {
	List           *UserList      `json:"list,omitempty"`
	User           *UserDetail    `json:"user,omitempty"`
	Quotas         *Quotas        `json:"quotas,omitempty"`
	Secret         *Secret        `json:"secret,omitempty"`
	SecretWithheld bool           `json:"secret_withheld,omitempty"`
	Multisite      *MultisiteTree `json:"multisite,omitempty"`
	BucketStats    *BucketStats   `json:"bucket_stats,omitempty"`
	BucketTraffic  *BucketTraffic `json:"bucket_traffic,omitempty"`
	BucketList     *BucketList    `json:"bucket_list,omitempty"`
	RateLimit      *RateLimit     `json:"rate_limit,omitempty"`
	// Before is the guard read of a bucket write, and RateLimitBefore the rate limit read before a rate limit write:
	// the audit's previous values. A bucket write that failed after its guard read carries them too, so the audit of
	// an unknown outcome still names what the bucket held (docs/specs/object-buckets.md, criteria 14, 17 and 21).
	Before *BucketStats `json:"before,omitempty"`
	// After is the settle read of a removal the gateway gave no outcome for (docs/specs/object-buckets.md, D4).
	After           *RemovalRead `json:"after,omitempty"`
	RateLimitBefore *RateLimit   `json:"rate_limit_before,omitempty"`
}

// MultisiteZone is one zone of a zone group's period. Only these members leave the agent: the zone's
// system key, which the gateway's zone configuration holds, is never read (docs/specs/object-storage.md, D103).
type MultisiteZone struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	Endpoints   []string `json:"endpoints"`
	IsMaster    bool     `json:"is_master"` // the zone's id is the group's master_zone
	ReadOnly    bool     `json:"read_only"`
	TierType    string   `json:"tier_type"`
	SyncFromAll bool     `json:"sync_from_all"`
}

// MultisiteZoneGroup is one zone group of a realm's current period.
type MultisiteZoneGroup struct {
	ID           string          `json:"id"`
	Name         string          `json:"name"`
	IsMaster     bool            `json:"is_master"`
	MasterZoneID string          `json:"master_zone_id"`
	Endpoints    []string        `json:"endpoints"`
	Hostnames    []string        `json:"hostnames"`
	Zones        []MultisiteZone `json:"zones"`
}

// MultisiteRealm is one realm with the zone groups of its current period.
type MultisiteRealm struct {
	ID                string               `json:"id"`
	Name              string               `json:"name"`
	Default           bool                 `json:"default"`
	CurrentPeriod     string               `json:"current_period"`
	Epoch             int64                `json:"epoch"`
	MasterZoneGroupID string               `json:"master_zone_group_id"`
	ZoneGroups        []MultisiteZoneGroup `json:"zone_groups"`
}

// MultisiteTree is the answer of rgw_multisite_get (docs/specs/rgw-admin-operations.md).
type MultisiteTree struct {
	DefaultRealmID string           `json:"default_realm_id"`
	Realms         []MultisiteRealm `json:"realms"`
	Truncated      bool             `json:"truncated"`
	Unread         []string         `json:"unread"`
}

// Bounds of the multisite read (docs/specs/rgw-admin-operations.md, multisite read).
const (
	MultisiteMaxRealms     = 50
	MultisiteMaxZoneGroups = 50
	MultisiteMaxZones      = 100
)

// RemovalRead is the one read the agent makes of a bucket after a removal whose outcome the gateway did not give:
// whether the gateway answered the removal at all, whether the bucket is still there, whether it is the instance the
// guard read saw (the id never leaves the agent) and what it holds now.
type RemovalRead struct {
	Answered        bool  `json:"answered"`
	Present         bool  `json:"present"`
	SameInstance    bool  `json:"same_instance"`
	Objects         int64 `json:"objects"`
	SizeActualBytes int64 `json:"size_actual_bytes"`
}
