package rgwadmin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// The multisite read (docs/specs/rgw-admin-operations.md, multisite read; docs/specs/object-storage.md,
// criterion 340) sends the signed requests of signed.go: exactly the two realm paths, not /admin/config, whose
// answer holds the zone's system key, and no user or metadata path.
const multisiteBudget = 20 * time.Second

// gatewayStatusError is a gateway failure body ({"Code":...}) read as go-ceph reads it, so errors.Is finds the
// same reasons (admin.ErrAccessDenied). Its text is never returned or logged outside this package.
type gatewayStatusError struct{ Code, RequestID, HostID string }

func (e gatewayStatusError) Error() string {
	return fmt.Sprintf("%s %s %s", e.Code, e.RequestID, e.HostID)
}

// Is reports a go-ceph reason with the same code, as go-ceph's own status errors do.
func (e gatewayStatusError) Is(target error) bool { return target != nil && target.Error() == e.Code }

func statusErrorOf(body []byte) error {
	var doc gatewayStatusError
	_ = json.Unmarshal(body, &doc)
	return doc
}

// ---- typed decoders: only these members are read, so no other member can be returned or logged ----

// flexBool reads a JSON boolean or the strings RGW's older formatters write ("true", "false", "1", "0"). A member
// that is present but is none of these is an error, not false; null and an absent member leave the zero value.
type flexBool bool

func (b *flexBool) UnmarshalJSON(d []byte) error {
	v := strings.Trim(strings.TrimSpace(string(d)), `"`)
	switch v {
	case "true", "1":
		*b = true
	case "false", "0":
		*b = false
	case "null":
		if strings.TrimSpace(string(d)) != "null" {
			return fmt.Errorf("not a boolean")
		}
	default:
		return fmt.Errorf("not a boolean")
	}
	return nil
}

// flexInt reads a JSON number or a numeric string. A member that is present but is not an integer is an error,
// never a zero (which RGW reads as "no limit"); null and an absent member leave the zero value.
type flexInt int64

func (n *flexInt) UnmarshalJSON(d []byte) error {
	v := strings.Trim(strings.TrimSpace(string(d)), `"`)
	if v == "null" {
		return nil
	}
	parsed, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return fmt.Errorf("not an integer")
	}
	*n = flexInt(parsed)
	return nil
}

type wireRealmList struct {
	DefaultInfo string   `json:"default_info"`
	Realms      []string `json:"realms"`
}

type wireRealm struct {
	ID            string  `json:"id"`
	Name          string  `json:"name"`
	CurrentPeriod string  `json:"current_period"`
	Epoch         flexInt `json:"epoch"`
}

type wireZone struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	Endpoints   []string `json:"endpoints"`
	ReadOnly    flexBool `json:"read_only"`
	TierType    string   `json:"tier_type"`
	SyncFromAll flexBool `json:"sync_from_all"`
}

type wireZoneGroup struct {
	ID         string     `json:"id"`
	Name       string     `json:"name"`
	IsMaster   flexBool   `json:"is_master"`
	MasterZone string     `json:"master_zone"`
	Endpoints  []string   `json:"endpoints"`
	Hostnames  []string   `json:"hostnames"`
	Zones      []wireZone `json:"zones"`
}

type wirePeriod struct {
	MasterZoneGroup string `json:"master_zonegroup"`
	PeriodMap       struct {
		ZoneGroups []wireZoneGroup `json:"zonegroups"`
	} `json:"period_map"`
}

// decodeMember reads a document that RGW may wrap in its member name ({"realm": {...}}) or send bare. A
// wrapper is recognised only when the document has the member and it is an object.
func decodeMember(body []byte, member string, into any) error {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(body, &top); err != nil {
		return err
	}
	if raw, ok := top[member]; ok && len(raw) > 0 && raw[0] == '{' {
		return json.Unmarshal(raw, into)
	}
	return json.Unmarshal(body, into)
}

func orEmpty(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

// opMultisiteGet lists the realms, then reads each realm and its current period. A realm or period that
// cannot be read is in unread; a gateway that refuses the admin user, or any failure of the list itself, is
// the operation's refusal. Bounds: criterion 340.
func opMultisiteGet(ctx context.Context, s *session, _ map[string]string) (api.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, multisiteBudgetOf(s))
	defer cancel()
	listBody, err := s.rawGet(ctx, pathRealm, url.Values{"list": {""}})
	if err != nil {
		return api.Result{}, multisiteFailure(err)
	}
	var list wireRealmList
	if err = json.Unmarshal(listBody, &list); err != nil || list.Realms == nil {
		return api.Result{}, refuse(api.CodeInvalidResponse, false)
	}
	tree := &api.MultisiteTree{DefaultRealmID: list.DefaultInfo, Realms: []api.MultisiteRealm{}, Unread: []string{}}
	names := append([]string(nil), list.Realms...)
	sort.Strings(names)
	if len(names) > api.MultisiteMaxRealms {
		tree.Truncated = true
		names = names[:api.MultisiteMaxRealms]
	}
	for i, name := range names {
		if ctx.Err() != nil {
			tree.Truncated = true
			tree.Unread = append(tree.Unread, names[i:]...)
			break
		}
		realm, unread, truncated, err := s.readRealm(ctx, name, tree.DefaultRealmID)
		if err != nil {
			return api.Result{}, err
		}
		tree.Truncated = tree.Truncated || truncated
		if unread {
			tree.Unread = append(tree.Unread, name)
			continue
		}
		tree.Realms = append(tree.Realms, realm)
	}
	return api.Result{Multisite: tree}, nil
}

func multisiteBudgetOf(s *session) time.Duration {
	if s.e.timeouts.multisite > 0 {
		return s.e.timeouts.multisite
	}
	return multisiteBudget
}

// multisiteFailure keeps a refusal and turns a too-large answer into an unreadable one.
func multisiteFailure(err error) error {
	if errors.Is(err, errMultisiteTooLarge) {
		return refuse(api.CodeInvalidResponse, false)
	}
	return err
}

// readRealm reads one realm and its period. unread is true for a realm the gateway cannot tell (an unknown
// name, an uncommitted realm with no period, an answer that is too large or cannot be read); err is set only
// for what is the operation's own failure: the admin user refused, or the gateway unreachable.
func (s *session) readRealm(ctx context.Context, name, defaultID string) (realm api.MultisiteRealm, unread, truncated bool, err error) {
	body, err := s.rawGet(ctx, pathRealm, url.Values{"name": {name}})
	if skip, fatal := s.softFailure(ctx, err); skip || fatal != nil {
		return realm, true, errors.Is(err, errMultisiteTooLarge), fatal
	}
	var wr wireRealm
	if decodeMember(body, "realm", &wr) != nil || wr.ID == "" || wr.CurrentPeriod == "" {
		return realm, true, false, nil
	}
	body, err = s.rawGet(ctx, pathRealmPeriod, url.Values{"realm_id": {wr.ID}})
	if skip, fatal := s.softFailure(ctx, err); skip || fatal != nil {
		return realm, true, errors.Is(err, errMultisiteTooLarge), fatal
	}
	var wp wirePeriod
	if decodeMember(body, "period", &wp) != nil || wp.PeriodMap.ZoneGroups == nil {
		return realm, true, false, nil
	}
	realm, truncated = assembleRealm(name, defaultID, wr, wp)
	return realm, false, truncated, nil
}

// assembleRealm projects the typed documents into the result: names, ids, flags, period ids, epochs and
// endpoints, sorted, within the bounds of criterion 340. truncated is true when a bound cut the tree.
func assembleRealm(name, defaultID string, wr wireRealm, wp wirePeriod) (realm api.MultisiteRealm, truncated bool) {
	realm = api.MultisiteRealm{
		ID: wr.ID, Name: firstNonEmpty(wr.Name, name), Default: wr.ID == defaultID, CurrentPeriod: wr.CurrentPeriod,
		Epoch: int64(wr.Epoch), MasterZoneGroupID: wp.MasterZoneGroup, ZoneGroups: []api.MultisiteZoneGroup{},
	}
	groups := wp.PeriodMap.ZoneGroups
	sort.SliceStable(groups, func(i, j int) bool { return groups[i].Name < groups[j].Name })
	if len(groups) > api.MultisiteMaxZoneGroups {
		truncated = true
		groups = groups[:api.MultisiteMaxZoneGroups]
	}
	for _, g := range groups {
		out := api.MultisiteZoneGroup{
			ID: g.ID, Name: g.Name, IsMaster: bool(g.IsMaster) || (wp.MasterZoneGroup != "" && g.ID == wp.MasterZoneGroup),
			MasterZoneID: g.MasterZone, Endpoints: orEmpty(g.Endpoints), Hostnames: orEmpty(g.Hostnames), Zones: []api.MultisiteZone{},
		}
		zones := g.Zones
		sort.SliceStable(zones, func(i, j int) bool { return zones[i].Name < zones[j].Name })
		if len(zones) > api.MultisiteMaxZones {
			truncated = true
			zones = zones[:api.MultisiteMaxZones]
		}
		for _, z := range zones {
			out.Zones = append(out.Zones, api.MultisiteZone{
				ID: z.ID, Name: z.Name, Endpoints: orEmpty(z.Endpoints), IsMaster: z.ID != "" && z.ID == g.MasterZone,
				ReadOnly: bool(z.ReadOnly), TierType: z.TierType, SyncFromAll: bool(z.SyncFromAll),
			})
		}
		realm.ZoneGroups = append(realm.ZoneGroups, out)
	}
	return realm, truncated
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// softFailure splits the failure of one realm's request: nil is a success, skip is an unreadable realm that
// goes to unread, fatal is the operation's own failure (the gateway refused the admin user, the certificate
// failed, the gateway cannot be reached).
func (s *session) softFailure(ctx context.Context, err error) (skip bool, fatal error) {
	if err == nil {
		return false, nil
	}
	if errors.Is(err, errMultisiteTooLarge) || ctx.Err() != nil {
		return true, nil
	}
	code, ok := CodeOf(err)
	if !ok {
		return true, nil
	}
	switch code {
	case api.CodeAdminRefused, api.CodeTLSUnverified, api.CodeUnreachable, api.CodeInvalidArguments:
		return false, err
	}
	return true, nil
}
