package rgwadmin

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/ceph/go-ceph/rgw/admin"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

const leakCanary = "LEAK-CANARY-9f3a"

// FuzzRGWResultsCarryNoSecretOutsideTheShowOnceField: criterion 17. Any user
// document the gateway might answer, with a canary in every secret-bearing
// field (secret keys, Swift secrets, temporary URL keys, MFA ids) and in
// every field the result does not name, projects to a result without it.
func FuzzRGWResultsCarryNoSecretOutsideTheShowOnceField(f *testing.F) {
	f.Add(`{"user_id":"a","display_name":"A","keys":[{"user":"a","access_key":"AK","secret_key":"x"}],"swift_keys":[{"user":"a:s","secret_key":"x"}],"caps":[{"type":"users","perm":"read"}],"subusers":[{"id":"a:s","permissions":"full-control"}]}`)
	f.Add(`{"keys":[{}],"swift_keys":[{}],"temp_url_keys":[1],"mfa_ids":["x"],"user_quota":{"enabled":true,"max_size":-1}}`)
	f.Add(`{"suspended":1,"max_buckets":-5,"stats":{"size":1},"placement_tags":["x"],"account_id":"RGW1"}`)
	f.Fuzz(func(t *testing.T, doc string) {
		var u admin.User
		if json.Unmarshal([]byte(doc), &u) != nil {
			return
		}
		for i := range u.Keys {
			u.Keys[i].SecretKey = leakCanary
		}
		for i := range u.SwiftKeys {
			u.SwiftKeys[i].SecretKey = leakCanary
		}
		u.TempURLKeys = []any{leakCanary}
		u.MfaIds = []any{leakCanary}
		u.Type, u.DefaultPlacement, u.DefaultStorageClass, u.Tenant, u.AccountID = leakCanary, leakCanary, leakCanary, leakCanary, leakCanary
		u.PlacementTags = []string{leakCanary}
		res := api.Result{User: detailOf(u, false, false), List: &api.UserList{Users: []api.UserSummary{summaryOf(u, true, false)}}}
		out, err := json.Marshal(res)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(out), leakCanary) {
			t.Fatalf("a secret or an unnamed field reached the result: %s", out)
		}
		// Only the fields of the result shapes exist at all.
		var generic map[string]map[string]json.RawMessage
		_ = json.Unmarshal(out, &generic)
		for _, name := range []string{"temp_url_keys", "mfa_ids", "secret_key", "stats", "placement_tags", "account_id", "type"} {
			if _, has := generic["user"][name]; has {
				t.Fatalf("result names %q", name)
			}
		}
	})
}
