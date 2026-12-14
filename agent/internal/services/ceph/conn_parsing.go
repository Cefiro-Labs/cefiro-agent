package ceph

import (
	"encoding/base64"
	"errors"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// parseMonSecret extracts the ceph user and key from a rook mon Secret. Only
// ceph-username and ceph-secret are accepted.
func parseMonSecret(u *unstructured.Unstructured) (string, string, error) {
	data, found, err := unstructured.NestedStringMap(u.Object, "data")
	if err != nil || !found {
		return "", "", errors.New("data field missing in Secret")
	}

	userEnc, okUser := data["ceph-username"]
	keyEnc, okKey := data["ceph-secret"]
	if !okUser || !okKey {
		return "", "", errors.New("missing ceph-username or ceph-secret in Secret")
	}

	// Secret `data` values are always base64 on the wire, so decode strictly:
	// guessing ("decode if it happens to parse") silently double-decodes
	// base64-shaped plaintext (Ceph keys are base64-shaped) into garbage.
	userRaw, err := base64.StdEncoding.DecodeString(userEnc)
	if err != nil {
		return "", "", errors.New("ceph-username in Secret is not valid base64: " + err.Error())
	}
	keyRaw, err := base64.StdEncoding.DecodeString(keyEnc)
	if err != nil {
		return "", "", errors.New("ceph-secret in Secret is not valid base64: " + err.Error())
	}

	user := strings.TrimSpace(string(userRaw))
	key := strings.TrimSpace(string(keyRaw))
	if user == "" || key == "" {
		return "", "", errors.New("empty ceph-username or ceph-secret in Secret")
	}

	return user, key, nil
}

// parseMonEndpoints parses the rook-ceph-mon-endpoints ConfigMap data
// and returns a list of mon hosts (host:port or IP:port).
func parseMonEndpoints(u *unstructured.Unstructured) []string {
	data, found, _ := unstructured.NestedStringMap(u.Object, "data")
	if !found {
		return nil
	}
	if raw, ok := data["data"]; ok && strings.TrimSpace(raw) != "" {
		return normalizeMonHosts(raw)
	}
	if raw, ok := data["mon_host"]; ok && strings.TrimSpace(raw) != "" {
		return normalizeMonHosts(raw)
	}
	return nil
}

// parseCephClusterName extracts the cluster name from a CephCluster resource.
// It returns the metadata.name of the CephCluster resource.
func parseCephClusterName(u *unstructured.Unstructured) string {
	if u == nil {
		return ""
	}
	name := u.GetName()
	if name == "" {
		return ""
	}
	return strings.TrimSpace(name)
}

func normalizeMonHosts(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	res := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		// strip optional "a="/"b=" prefixes seen in some rook formats
		if idx := strings.Index(p, "="); idx > 0 {
			p = strings.TrimSpace(p[idx+1:])
		}
		res = append(res, p)
	}
	// Rook writes the endpoint list by ranging over a Go map, so each rewrite
	// may reorder the same mons. Order means nothing to librados; sorting
	// keeps a reorder from looking like new material (a notify and a redial).
	slices.Sort(res)
	return res
}
