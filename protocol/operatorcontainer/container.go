// Package operatorcontainer identifies the workload container of a stored Rook or CSI operator.
package operatorcontainer

import (
	"fmt"
	"strings"
)

// Profile describes a container as installed upstream. Its image may come from a mirror.
type Profile struct{ name, repository string }

var Rook = Profile{"rook-ceph-operator", "rook/ceph"}
var CSI = Profile{"manager", "ceph-csi-operator"}

// ImageParts splits an image reference without treating a digest or registry port as its tag.
func ImageParts(image string) (repository, tag string) {
	image, _, _ = strings.Cut(image, "@")
	if i := strings.LastIndexByte(image, ':'); i > strings.LastIndexByte(image, '/') {
		return image[:i], image[i+1:]
	}
	return image, ""
}

// MatchesImage recognizes the upstream repository at any registry or mirror.
func (p Profile) MatchesImage(image string) bool {
	repo, _ := ImageParts(strings.ToLower(image))
	return repo == p.repository || strings.HasSuffix(repo, "/"+p.repository)
}

// Select prefers the upstream container name, then a unique matching image. A legacy
// template with just one container has no ambiguity. A tie has no observable operator.
func (p Profile) Select(containers []any) map[string]any {
	var byImage map[string]any
	matches := 0
	for _, entry := range containers {
		c, _ := entry.(map[string]any)
		if c["name"] == p.name {
			return c
		}
		image, _ := c["image"].(string)
		if p.MatchesImage(image) {
			byImage = c
			matches++
		}
	}
	if matches == 1 {
		return byImage
	}
	if len(containers) == 1 {
		c, _ := containers[0].(map[string]any)
		return c
	}
	return nil
}

// SQL is the PostgreSQL counterpart to Select. document is a fixed SQL column
// expression supplied by the query. Empty or malformed arrays yield SQL NULL.
func (p Profile) SQL(document string) string {
	return fmt.Sprintf(`(SELECT CASE WHEN count(*)=1 THEN (array_agg(item))[1] END
  FROM (SELECT item, count(*) OVER () AS total,
     CASE WHEN item->>'name'='%s' THEN 1 WHEN item->>'image' ~* '(^|/)%s(:|@|$)' THEN 2 ELSE 3 END AS priority
    FROM jsonb_array_elements(jsonb_path_query_array(%s,'strict $.spec.template.spec.containers[*]','{}',true)) parts(item)) candidates
  WHERE priority<3 OR total=1 GROUP BY priority ORDER BY priority LIMIT 1)`, p.name, p.repository, document)
}
