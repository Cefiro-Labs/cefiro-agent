package ceph

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// parseCephxInventory projects only names and cipher types. Never forward raw auth
// output, capabilities, key material or Ceph error bodies to the API.
func parseCephxInventory(keys, health []byte) (*cephx.Inventory, error) {
	var dump struct {
		Data *struct {
			Secrets []struct {
				Entity struct {
					Type string `json:"type_str"`
					ID   string `json:"id"`
				} `json:"entity"`
				Auth struct {
					Key struct {
						Type string `json:"type_str"`
					} `json:"key"`
					Pending struct {
						Type string `json:"type_str"`
					} `json:"pending_key"`
				} `json:"auth"`
			} `json:"secrets"`
		} `json:"data"`
	}
	var h struct {
		Status string                     `json:"status"`
		Checks map[string]json.RawMessage `json:"checks"`
		Mutes  []struct {
			Code string `json:"code"`
		} `json:"mutes"`
	}
	if json.Unmarshal(keys, &dump) != nil || dump.Data == nil || len(dump.Data.Secrets) == 0 || json.Unmarshal(health, &h) != nil || h.Checks == nil || h.Mutes == nil {
		return nil, fmt.Errorf("ceph returned an incomplete key inventory or health response")
	}
	out := &cephx.Inventory{Entities: []cephx.Entity{}, InsecureCodes: []string{}, MutedCodes: []string{}}
	out.HealthStatus = h.Status
	out.HealthChecks = []string{}
	seen := map[string]bool{}
	for _, s := range dump.Data.Secrets {
		name := s.Entity.Type + "." + s.Entity.ID
		if s.Entity.Type == "" || seen[name] || s.Auth.Key.Type == "" || s.Auth.Pending.Type == "" {
			return nil, fmt.Errorf("ceph returned an incomplete or duplicate key entry")
		}
		seen[name] = true
		out.Entities = append(out.Entities, cephx.Entity{Name: name, KeyType: s.Auth.Key.Type, PendingKeyType: s.Auth.Pending.Type})
	}
	for code, raw := range h.Checks {
		out.HealthChecks = append(out.HealthChecks, code)
		if strings.HasPrefix(code, "AUTH_INSECURE") {
			out.InsecureCodes = append(out.InsecureCodes, code)
		}
		// Ceph keeps a muted check here with "muted": true; an entry that
		// does not decode counts as unmuted.
		var check struct {
			Severity string `json:"severity"`
			Muted    bool   `json:"muted"`
		}
		if json.Unmarshal(raw, &check) == nil && check.Muted && check.Severity == "HEALTH_WARN" {
			out.MutedHealthChecks = append(out.MutedHealthChecks, code)
		}
	}
	sort.Slice(out.Entities, func(i, j int) bool { return out.Entities[i].Name < out.Entities[j].Name })
	for _, mute := range h.Mutes {
		if strings.HasPrefix(mute.Code, "AUTH_INSECURE") {
			out.MutedCodes = append(out.MutedCodes, mute.Code)
		}
	}
	sort.Strings(out.MutedCodes)
	sort.Strings(out.InsecureCodes)
	sort.Strings(out.HealthChecks)
	sort.Strings(out.MutedHealthChecks)
	return out, nil
}
