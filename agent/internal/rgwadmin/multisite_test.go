package rgwadmin

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// Criterion 340 (docs/specs/object-storage.md) and the multisite read section of
// docs/specs/rgw-admin-operations.md: the executor sends three signed paths and no other, reads typed members
// only and bounds what it returns.

const systemKeyCanary = "CANARY-SYSTEM-KEY-ZONE"

// multisiteGateway answers the three paths from fixtures; every other path is a test failure.
type multisiteGateway struct {
	t        *testing.T
	list     string
	realms   map[string]string // name -> realm document
	periods  map[string]string // realm id -> period document
	wrapped  bool
	requests []string
}

func (g *multisiteGateway) handler(r *http.Request) (int, string) {
	g.requests = append(g.requests, r.URL.Path+"?"+r.URL.RawQuery)
	if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
		g.t.Errorf("request %s is not signed", r.URL.Path)
	}
	q := r.URL.Query()
	switch {
	case r.Method != http.MethodGet:
		g.t.Errorf("method %s", r.Method)
		return 405, ""
	case r.URL.Path == "/admin/realm" && q.Has("list"):
		return 200, g.list
	case r.URL.Path == "/admin/realm" && q.Has("name"):
		doc, ok := g.realms[q.Get("name")]
		if !ok {
			return gwErr(404, "NoSuchKey")
		}
		return 200, g.wrap("realm", doc)
	case r.URL.Path == "/admin/realm/period":
		doc, ok := g.periods[q.Get("realm_id")]
		if !ok {
			return gwErr(404, "NoSuchKey")
		}
		return 200, g.wrap("period", doc)
	}
	g.t.Errorf("unexpected path %s", r.URL.String())
	return gwErr(404, "NoSuchKey")
}

func (g *multisiteGateway) wrap(member, doc string) string {
	if g.wrapped {
		return `{"` + member + `":` + doc + `}`
	}
	return doc
}

func realmDoc(id, name, period string, epoch any) string {
	return fmt.Sprintf(`{"id":%q,"name":%q,"current_period":%q,"epoch":%v}`, id, name, period, epoch)
}

// periodDoc is a period with one zone group of two zones; it carries members no result may name.
func periodDoc(master string) string {
	return `{"id":"p1","epoch":3,"predecessor_uuid":"p0","sync_status":["` + systemKeyCanary + `"],"period_map":{"id":"p1",` +
		`"zonegroups":[{"id":"zg-eu","name":"eu","api_name":"eu","is_master":"true","endpoints":["https://eu.example"],"hostnames":["eu.example"],` +
		`"master_zone":"z-b","zones":[` +
		`{"id":"z-b","name":"eu-b","endpoints":["https://b.example"],"log_meta":"false","read_only":"false","tier_type":"","sync_from_all":"true","system_key":{"access_key":"` + systemKeyCanary + `","secret_key":"` + systemKeyCanary + `"}},` +
		`{"id":"z-a","name":"eu-a","endpoints":["https://a.example"],"read_only":true,"tier_type":"archive","sync_from_all":false}` +
		`],"placement_targets":[{"name":"default-placement"}]}]},"master_zonegroup":"` + master + `","period_config":{"bucket_quota":{"enabled":false}},"realm_id":"r1"}`
}

func gatewayEnv(t *testing.T, g *multisiteGateway) *env {
	e := newEnv(t)
	g.t = t
	e.rgw.override = g.handler
	return e
}

func baseGateway() *multisiteGateway {
	return &multisiteGateway{
		list:    `{"default_info":"r1","realms":["prod","spare"]}`,
		realms:  map[string]string{"prod": realmDoc("r1", "prod", "p1", 3), "spare": realmDoc("r2", "spare", "p2", `"7"`)},
		periods: map[string]string{"r1": periodDoc("zg-eu"), "r2": periodDoc("zg-eu")},
	}
}

func TestMultisiteGetReadsThreeSignedPathsAndNothingElse(t *testing.T) {
	for _, wrapped := range []bool{false, true} {
		t.Run(fmt.Sprintf("wrapped=%v", wrapped), func(t *testing.T) {
			g := baseGateway()
			g.wrapped = wrapped
			e := gatewayEnv(t, g)
			res, err := e.run(api.OpMultisiteGet)
			require.NoError(t, err)
			tree := res.Multisite
			require.NotNil(t, tree)
			assert.Equal(t, "r1", tree.DefaultRealmID)
			require.Len(t, tree.Realms, 2)
			prod := tree.Realms[0]
			assert.Equal(t, "prod", prod.Name)
			assert.True(t, prod.Default)
			assert.Equal(t, "p1", prod.CurrentPeriod)
			assert.EqualValues(t, 3, prod.Epoch)
			assert.Equal(t, "zg-eu", prod.MasterZoneGroupID)
			assert.False(t, tree.Realms[1].Default)
			assert.EqualValues(t, 7, tree.Realms[1].Epoch, "a numeric string is a number")
			require.Len(t, prod.ZoneGroups, 1)
			zg := prod.ZoneGroups[0]
			assert.Equal(t, "eu", zg.Name)
			assert.True(t, zg.IsMaster)
			assert.Equal(t, "z-b", zg.MasterZoneID)
			assert.Equal(t, []string{"https://eu.example"}, zg.Endpoints)
			assert.Equal(t, []string{"eu.example"}, zg.Hostnames)
			require.Len(t, zg.Zones, 2)
			assert.Equal(t, "eu-a", zg.Zones[0].Name, "zones are sorted by name")
			assert.False(t, zg.Zones[0].IsMaster)
			assert.True(t, zg.Zones[0].ReadOnly)
			assert.Equal(t, "archive", zg.Zones[0].TierType)
			assert.False(t, zg.Zones[0].SyncFromAll)
			assert.True(t, zg.Zones[1].IsMaster, "the zone whose id is the group's master_zone")
			assert.True(t, zg.Zones[1].SyncFromAll)
			assert.False(t, tree.Truncated)
			assert.Empty(t, tree.Unread)
			assert.NotNil(t, tree.Unread)

			raw, _ := json.Marshal(res)
			assert.NotContains(t, string(raw), systemKeyCanary, "no other member of the gateway's answer reaches the result")
			assert.NotContains(t, string(raw), "system_key")

			// Exactly the three paths, the list first, then each realm and its period.
			assert.Equal(t, []string{
				"/admin/realm?format=json&list=",
				"/admin/realm?format=json&name=prod", "/admin/realm/period?format=json&realm_id=r1",
				"/admin/realm?format=json&name=spare", "/admin/realm/period?format=json&realm_id=r2",
			}, g.requests)
			assert.Empty(t, e.rgw.writes())
			assert.Equal(t, 5, len(e.rgw.seen()))
		})
	}
}

func TestMultisiteGetOmitsWhatItCannotRead(t *testing.T) {
	t.Run("a missing list or period map cannot establish an empty topology", func(t *testing.T) {
		for _, list := range []string{"null", "{}", `{"realms":null}`} {
			g := baseGateway()
			g.list = list
			_, err := gatewayEnv(t, g).run(api.OpMultisiteGet)
			wantCode(t, err, api.CodeInvalidResponse)
		}
		for _, period := range []string{"null", "{}", `{"period_map":{"zonegroups":null}}`} {
			g := baseGateway()
			g.periods["r1"] = period
			res, err := gatewayEnv(t, g).run(api.OpMultisiteGet)
			require.NoError(t, err)
			require.Contains(t, res.Multisite.Unread, "prod")
		}
	})
	t.Run("an unknown realm and an uncommitted realm are unread, not an error", func(t *testing.T) {
		g := baseGateway()
		g.list = `{"default_info":"","realms":["prod","gone","fresh"]}`
		g.realms["fresh"] = realmDoc("r3", "fresh", "", 0)
		e := gatewayEnv(t, g)
		res, err := e.run(api.OpMultisiteGet)
		require.NoError(t, err)
		assert.Equal(t, []string{"fresh", "gone"}, sortedCopy(res.Multisite.Unread))
		require.Len(t, res.Multisite.Realms, 1)
		assert.Equal(t, "prod", res.Multisite.Realms[0].Name)
		for _, r := range g.requests {
			assert.NotContains(t, r, "realm_id=r3", "a realm with no period is not asked for it")
		}
	})
	t.Run("a period that cannot be read leaves no partial realm", func(t *testing.T) {
		g := baseGateway()
		delete(g.periods, "r2")
		e := gatewayEnv(t, g)
		res, err := e.run(api.OpMultisiteGet)
		require.NoError(t, err)
		assert.Equal(t, []string{"spare"}, res.Multisite.Unread)
		require.Len(t, res.Multisite.Realms, 1)
	})
	t.Run("a document that is not a realm is unread", func(t *testing.T) {
		g := baseGateway()
		g.realms["prod"] = `[1,2]`
		e := gatewayEnv(t, g)
		res, err := e.run(api.OpMultisiteGet)
		require.NoError(t, err)
		assert.Equal(t, []string{"prod"}, res.Multisite.Unread)
	})
	t.Run("an empty gateway is an empty tree", func(t *testing.T) {
		g := &multisiteGateway{list: `{"default_info":"","realms":[]}`}
		e := gatewayEnv(t, g)
		res, err := e.run(api.OpMultisiteGet)
		require.NoError(t, err)
		assert.Empty(t, res.Multisite.Realms)
		assert.NotNil(t, res.Multisite.Realms)
	})
}

func sortedCopy(in []string) []string {
	out := append([]string(nil), in...)
	for i := range out {
		for j := i + 1; j < len(out); j++ {
			if out[j] < out[i] {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	return out
}

func TestMultisiteGetRefusals(t *testing.T) {
	t.Run("the admin user without the zone capability is admin_refused", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.override = func(r *http.Request) (int, string) { return gwErr(403, "AccessDenied") }
		_, err := e.run(api.OpMultisiteGet)
		wantCode(t, err, api.CodeAdminRefused)
		assert.True(t, err.(*Error).MutationNotStarted())
		assert.Len(t, e.rgw.seen(), 1, "the first refusal ends the operation")
	})
	t.Run("a refusal of one realm is the operation's refusal", func(t *testing.T) {
		g := baseGateway()
		e := gatewayEnv(t, g)
		inner := e.rgw.override
		e.rgw.override = func(r *http.Request) (int, string) {
			if r.URL.Path == "/admin/realm/period" {
				return gwErr(403, "AccessDenied")
			}
			return inner(r)
		}
		_, err := e.run(api.OpMultisiteGet)
		wantCode(t, err, api.CodeAdminRefused)
	})
	t.Run("a list that is not JSON is an invalid response", func(t *testing.T) {
		g := &multisiteGateway{list: `<html>`}
		e := gatewayEnv(t, g)
		_, err := e.run(api.OpMultisiteGet)
		wantCode(t, err, api.CodeInvalidResponse)
	})
	t.Run("an answer above a megabyte is an invalid list or an unread realm", func(t *testing.T) {
		big := `{"default_info":"","realms":["` + strings.Repeat("x", 1<<20) + `"]}`
		g := &multisiteGateway{list: big}
		e := gatewayEnv(t, g)
		_, err := e.run(api.OpMultisiteGet)
		wantCode(t, err, api.CodeInvalidResponse)

		g = baseGateway()
		g.periods["r1"] = `{"junk":"` + strings.Repeat("y", 1<<20) + `"}`
		e = gatewayEnv(t, g)
		res, err := e.run(api.OpMultisiteGet)
		require.NoError(t, err)
		assert.True(t, res.Multisite.Truncated)
		assert.Equal(t, []string{"prod"}, res.Multisite.Unread)
	})
	t.Run("a gateway that cannot be reached", func(t *testing.T) {
		e := newEnv(t)
		e.server.Close()
		_, err := e.run(api.OpMultisiteGet)
		wantCode(t, err, api.CodeUnreachable)
	})
	t.Run("arguments beyond the store are refused before anything is sent", func(t *testing.T) {
		e := newEnv(t)
		_, _, err := e.exec.Execute(t.Context(), testStoreNS, api.OpMultisiteGet, baseArgs("uid", "alice"))
		wantCode(t, err, api.CodeInvalidArguments)
		assert.Empty(t, e.rgw.seen())
	})
	t.Run("the operation is a read: no managed-user check and no write", func(t *testing.T) {
		g := baseGateway()
		e := gatewayEnv(t, g)
		_, err := e.run(api.OpMultisiteGet)
		require.NoError(t, err)
		assert.Empty(t, e.kube.secretGets[1:], "the admin Secret is the only Secret read")
	})
}

func TestMultisiteGetBounds(t *testing.T) {
	t.Run("more than fifty realms are cut and truncated", func(t *testing.T) {
		g := &multisiteGateway{realms: map[string]string{}, periods: map[string]string{}}
		var names []string
		for i := 0; i < 53; i++ {
			name := fmt.Sprintf("r%02d", i)
			names = append(names, `"`+name+`"`)
			g.realms[name] = realmDoc("id-"+name, name, "p", 1)
			g.periods["id-"+name] = `{"period_map":{"zonegroups":[]}}`
		}
		g.list = `{"default_info":"","realms":[` + strings.Join(names, ",") + `]}`
		e := gatewayEnv(t, g)
		res, err := e.run(api.OpMultisiteGet)
		require.NoError(t, err)
		assert.Len(t, res.Multisite.Realms, api.MultisiteMaxRealms)
		assert.True(t, res.Multisite.Truncated)
	})
	t.Run("zone groups and zones are cut", func(t *testing.T) {
		var groups []string
		for i := 0; i < 52; i++ {
			var zones []string
			for z := 0; z < 102; z++ {
				zones = append(zones, fmt.Sprintf(`{"id":"z%d-%d","name":"z%03d"}`, i, z, z))
			}
			groups = append(groups, fmt.Sprintf(`{"id":"g%d","name":"g%02d","zones":[%s]}`, i, i, strings.Join(zones, ",")))
		}
		g := &multisiteGateway{
			list:    `{"default_info":"","realms":["prod"]}`,
			realms:  map[string]string{"prod": realmDoc("r1", "prod", "p1", 1)},
			periods: map[string]string{"r1": `{"period_map":{"zonegroups":[` + strings.Join(groups, ",") + `]}}`},
		}
		e := gatewayEnv(t, g)
		res, err := e.run(api.OpMultisiteGet)
		if err != nil { // 52 groups of 102 zones exceed a megabyte on some encodings: the realm is then unread
			t.Fatalf("unexpected refusal: %v", err)
		}
		if len(res.Multisite.Realms) == 1 {
			assert.Len(t, res.Multisite.Realms[0].ZoneGroups, api.MultisiteMaxZoneGroups)
			assert.Len(t, res.Multisite.Realms[0].ZoneGroups[0].Zones, api.MultisiteMaxZones)
		} else {
			assert.Equal(t, []string{"prod"}, res.Multisite.Unread)
		}
		assert.True(t, res.Multisite.Truncated)
	})
}

// FuzzMultisiteDocumentsCarryNoMemberTheResultDoesNotName: whatever the gateway answers, the assembled realm
// names only the members of the result type.
func FuzzMultisiteDocumentsCarryNoMemberTheResultDoesNotName(f *testing.F) {
	f.Add(realmDoc("r1", "prod", "p1", 3), periodDoc("zg-eu"))
	f.Add(`{"realm":{"id":"r","current_period":"p","system_key":"`+leakCanary+`"}}`, `{"period":{"period_map":{"zonegroups":[{"zones":[{"system_key":"`+leakCanary+`"}]}]}}}`)
	f.Fuzz(func(t *testing.T, realm, period string) {
		var wr wireRealm
		var wp wirePeriod
		if decodeMember([]byte(realm), "realm", &wr) != nil || decodeMember([]byte(period), "period", &wp) != nil {
			return
		}
		out, err := json.Marshal(func() api.MultisiteRealm { r, _ := assembleRealm("n", "d", wr, wp); return r }())
		if err != nil {
			t.Fatal(err)
		}
		var generic map[string]json.RawMessage
		_ = json.Unmarshal(out, &generic)
		for name := range generic {
			switch name {
			case "id", "name", "default", "current_period", "epoch", "master_zone_group_id", "zone_groups":
			default:
				t.Fatalf("the realm names %q", name)
			}
		}
	})
}
