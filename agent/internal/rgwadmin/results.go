package rgwadmin

import (
	"math"
	"time"

	"github.com/ceph/go-ceph/rgw/admin"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// The projections below copy field by field from go-ceph's documents: nothing
// else of the gateway's answer, secret keys and Swift secrets included, reaches
// a result (criterion 17).

func intOf(p *int) int {
	if p == nil {
		return 0
	}
	return *p
}

func quotaOf(q admin.QuotaSpec) api.Quota {
	out := api.Quota{MaxSize: -1, MaxObjects: -1}
	if q.Enabled != nil {
		out.Enabled = *q.Enabled
	}
	if q.MaxSize != nil {
		out.MaxSize = *q.MaxSize
	}
	if q.MaxObjects != nil {
		out.MaxObjects = *q.MaxObjects
	}
	return out
}

// bytesOf is a gateway counter as a non-negative number: absent decodes to 0.
func bytesOf(p *uint64) int64 {
	if p == nil || *p > math.MaxInt64 {
		return 0
	}
	return int64(*p)
}

// bucketOf projects a bucket's name, owner, the rgw.main usage and its quota. An
// empty bucket has no rgw.main, so its three figures are 0.
func bucketOf(b admin.Bucket) *api.BucketStats {
	return &api.BucketStats{
		Bucket: b.Bucket, Owner: b.Owner,
		SizeBytes: bytesOf(b.Usage.RgwMain.Size), SizeActualBytes: bytesOf(b.Usage.RgwMain.SizeActual),
		Objects: bytesOf(b.Usage.RgwMain.NumObjects), Quota: quotaOf(b.BucketQuota),
	}
}

const (
	// trafficHours is the window of rgw_bucket_traffic: the current hour and the 23 before it.
	trafficHours = 24
	// usageTime is the gateway's date form for the start and end of a usage read (UTC).
	usageTime = "2006-01-02 15:04:05"
)

// addSat adds a gateway counter to a running sum, holding at the largest int64.
func addSat(sum int64, p uint64) int64 {
	n := bytesOf(&p)
	if sum > math.MaxInt64-n {
		return math.MaxInt64
	}
	return sum + n
}

// trafficOf sums the usage log's categories per hour for the entries of one bucket
// (the owner's other buckets and the hours outside the window are ignored) into 24
// hours in time order, an hour without an entry being zeros. Nothing else of the
// document, user ids and category names included, is projected (criterion 43).
func trafficOf(bucket string, u admin.Usage, first, end time.Time) *api.BucketTraffic {
	out := &api.BucketTraffic{Bucket: bucket, Start: first.Format(time.RFC3339), End: end.Format(time.RFC3339),
		Hours: make([]api.BucketTrafficHour, trafficHours)}
	for i := range out.Hours {
		out.Hours[i].Start = first.Add(time.Duration(i) * time.Hour).Format(time.RFC3339)
	}
	for _, e := range u.Entries {
		for _, b := range e.Buckets {
			if b.Bucket != bucket {
				continue
			}
			at := time.Unix(int64(min(b.Epoch, math.MaxInt32)), 0)
			if b.Epoch == 0 {
				t, err := time.Parse(usageTime, b.Time[:min(len(b.Time), len(usageTime))])
				if err != nil {
					continue
				}
				at = t
			}
			i := int(at.Sub(first) / time.Hour)
			if at.Before(first) || i >= trafficHours {
				continue
			}
			h := &out.Hours[i]
			for _, c := range b.Categories {
				h.Ops = addSat(h.Ops, c.Ops)
				h.SuccessfulOps = addSat(h.SuccessfulOps, c.SuccessfulOps)
				h.BytesSent = addSat(h.BytesSent, c.BytesSent)
				h.BytesReceived = addSat(h.BytesReceived, c.BytesReceived)
			}
		}
	}
	for _, h := range out.Hours {
		t := &out.Totals
		t.Ops, t.SuccessfulOps = addSat(t.Ops, uint64(h.Ops)), addSat(t.SuccessfulOps, uint64(h.SuccessfulOps))
		t.BytesSent, t.BytesReceived = addSat(t.BytesSent, uint64(h.BytesSent)), addSat(t.BytesReceived, uint64(h.BytesReceived))
	}
	return out
}

// accessOf maps RGW's subuser access replies back to the request forms.
func accessOf(a admin.SubuserAccess) string {
	switch a {
	case "read", "write":
		return string(a)
	case "read-write", "readwrite":
		return "readwrite"
	case "full-control", "full":
		return "full"
	}
	return "none"
}

func detailOf(u admin.User, system, adminFlag bool) *api.UserDetail {
	d := &api.UserDetail{
		UserID: u.ID, DisplayName: u.DisplayName, Email: u.Email,
		Suspended: intOf(u.Suspended) != 0, MaxBuckets: intOf(u.MaxBuckets),
		System: system, Admin: adminFlag, OpMask: u.OpMask,
		Keys: []api.Key{}, SwiftKeys: []api.SwiftKey{}, Subusers: []api.Subuser{}, Caps: []api.Cap{},
		UserQuota: quotaOf(u.UserQuota), BucketQuota: quotaOf(u.BucketQuota),
	}
	for _, k := range u.Keys {
		d.Keys = append(d.Keys, api.Key{User: k.User, AccessKey: k.AccessKey})
	}
	for _, k := range u.SwiftKeys {
		d.SwiftKeys = append(d.SwiftKeys, api.SwiftKey{User: k.User})
	}
	for _, s := range u.Subusers {
		d.Subusers = append(d.Subusers, api.Subuser{ID: s.Name, Access: accessOf(s.Access)})
	}
	for _, c := range u.Caps {
		d.Caps = append(d.Caps, api.Cap{Type: c.Type, Perm: c.Perm})
	}
	return d
}

func summaryOf(u admin.User, system, adminFlag bool) api.UserSummary {
	return api.UserSummary{
		UserID: u.ID, DisplayName: u.DisplayName, Email: u.Email,
		Suspended: intOf(u.Suspended) != 0, MaxBuckets: intOf(u.MaxBuckets),
		System: system, Admin: adminFlag,
		Keys: len(u.Keys), SwiftKeys: len(u.SwiftKeys), Subusers: len(u.Subusers), Caps: len(u.Caps),
	}
}
