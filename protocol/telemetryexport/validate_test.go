package telemetryexport

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func valid(kind, signal string) Destination {
	d := Destination{ID: "d1", Name: "Mimir", Kind: kind, Signal: signal, Enabled: true, Endpoint: "https://mimir.example.com/api/v1/push"}
	d.Normalize()
	return d
}

// TestDestinationValidationFollowsTheBounds: a destination is accepted only inside the spec's bounds, and a refusal
// names its field (docs/specs/telemetry-export.md, criterion 10).
func TestDestinationValidationFollowsTheBounds(t *testing.T) {
	for _, d := range []Destination{
		valid(KindRemoteWrite, SignalMetrics), valid(KindOTLP, SignalMetrics), valid(KindOTLP, SignalLogs),
		valid(KindLoki, SignalLogs), valid(KindHTTPJSON, SignalLogs),
	} {
		require.NoError(t, d.Validate(true), d.Kind)
	}
	many := func(n int) []string {
		list := make([]string, n)
		for i := range list {
			list[i] = "x"
		}
		return list
	}
	for name, tc := range map[string]struct {
		field  string
		change func(*Destination)
	}{
		"empty name":            {"name", func(d *Destination) { d.Name = "" }},
		"long name":             {"name", func(d *Destination) { d.Name = strings.Repeat("n", MaxNameLength+1) }},
		"long unicode name":     {"name", func(d *Destination) { d.Name = strings.Repeat("界", MaxNameLength+1) }},
		"control in name":       {"name", func(d *Destination) { d.Name = "a\nb" }},
		"unknown kind":          {"kind", func(d *Destination) { d.Kind = "syslog" }},
		"remote write of logs":  {"signal", func(d *Destination) { d.Signal = SignalLogs }},
		"no scheme":             {"endpoint", func(d *Destination) { d.Endpoint = "mimir.example.com/push" }},
		"ftp":                   {"endpoint", func(d *Destination) { d.Endpoint = "ftp://mimir.example.com/push" }},
		"userinfo":              {"endpoint", func(d *Destination) { d.Endpoint = "https://u:p@mimir.example.com/push" }},
		"query":                 {"endpoint", func(d *Destination) { d.Endpoint = "https://mimir.example.com/push?key=1" }},
		"fragment":              {"endpoint", func(d *Destination) { d.Endpoint = "https://mimir.example.com/push#x" }},
		"loopback":              {"endpoint", func(d *Destination) { d.Endpoint = "http://127.0.0.1:9090/push" }},
		"localhost":             {"endpoint", func(d *Destination) { d.Endpoint = "http://localhost:9090/push" }},
		"metadata address":      {"endpoint", func(d *Destination) { d.Endpoint = "http://169.254.169.254/latest" }},
		"ipv6 loopback":         {"endpoint", func(d *Destination) { d.Endpoint = "http://[::1]:9090/push" }},
		"unknown auth":          {"auth.kind", func(d *Destination) { d.Auth.Kind = "digest" }},
		"basic without user":    {"auth.username", func(d *Destination) { d.Auth = Auth{Kind: AuthBasic, Secret: "s"} }},
		"basic user with colon": {"auth.username", func(d *Destination) { d.Auth = Auth{Kind: AuthBasic, Username: "a:b", Secret: "s"} }},
		"bearer without secret": {"auth.secret", func(d *Destination) { d.Auth = Auth{Kind: AuthBearer} }},
		"secret with newline":   {"auth.secret", func(d *Destination) { d.Auth = Auth{Kind: AuthBearer, Secret: "a\nb"} }},
		"secret without auth":   {"auth.secret", func(d *Destination) { d.Auth = Auth{Kind: AuthNone, Secret: "s"} }},
		"header auth as Host":   {"auth.header", func(d *Destination) { d.Auth = Auth{Kind: AuthHeader, Header: "Host", Secret: "s"} }},
		"header auth not token": {"auth.header", func(d *Destination) { d.Auth = Auth{Kind: AuthHeader, Header: "X Key", Secret: "s"} }},
		"authorization header":  {"headers", func(d *Destination) { d.Headers = map[string]string{"Authorization": "Bearer x"} }},
		"content-type header":   {"headers", func(d *Destination) { d.Headers = map[string]string{"Content-Type": "text/plain"} }},
		"header value newline":  {"headers", func(d *Destination) { d.Headers = map[string]string{"X-Scope-OrgID": "a\r\nb"} }},
		"too many headers": {"headers", func(d *Destination) {
			for i := 0; i <= MaxHeaders; i++ {
				d.Headers["X-H"+string(rune('a'+i))] = "v"
			}
		}},
		"ca bundle not pem":        {"tls.ca_bundle", func(d *Destination) { d.TLS.CABundle = "not a certificate" }},
		"drop __name__":            {"labels.drop", func(d *Destination) { d.Labels.Drop = []string{NameLabel} }},
		"rename to __name__":       {"labels.rename", func(d *Destination) { d.Labels.Rename = map[string]string{"pool": NameLabel} }},
		"rename two to one":        {"labels.rename", func(d *Destination) { d.Labels.Rename = map[string]string{"a": "c", "b": "c"} }},
		"add invalid name":         {"labels.add", func(d *Destination) { d.Labels.Add = map[string]string{"my-label": "v"} }},
		"add empty value":          {"labels.add", func(d *Destination) { d.Labels.Add = map[string]string{"cluster": ""} }},
		"too many drops":           {"labels", func(d *Destination) { d.Labels.Drop = many(MaxDroppedLabels + 1) }},
		"too many includes":        {"metrics.include", func(d *Destination) { d.Metrics.Include = many(MaxFilterEntries + 1) }},
		"empty job":                {"metrics.jobs", func(d *Destination) { d.Metrics.Jobs = []string{""} }},
		"too many excluded jobs":   {"metrics.exclude_jobs", func(d *Destination) { d.Metrics.ExcludeJobs = many(MaxFilterEntries + 1) }},
		"excluded pods on metrics": {"logs.exclude_pods", func(d *Destination) { d.Logs.ExcludePods = []string{"rook-ceph-osd-*"} }},
		"log filter on metrics":    {"logs.namespaces", func(d *Destination) { d.Logs.Namespaces = []string{"rook-ceph"} }},
		"log line format":          {"format.log_line", func(d *Destination) { d.Format.LogLine = LogLineJSON }},
		"payload format":           {"format.payload", func(d *Destination) { d.Format.Payload = PayloadArray }},
		"compression":              {"format.compression", func(d *Destination) { d.Format.Compression = CompressionGzip }},
		"few items":                {"delivery.max_items", func(d *Destination) { d.Delivery.MaxItems = MinItems - 1 }},
		"many items":               {"delivery.max_items", func(d *Destination) { d.Delivery.MaxItems = MaxItems + 1 }},
		"long flush":               {"delivery.flush_seconds", func(d *Destination) { d.Delivery.FlushSeconds = MaxSeconds + 1 }},
		"negative timeout":         {"delivery.timeout_seconds", func(d *Destination) { d.Delivery.TimeoutSeconds = -1 }},
	} {
		t.Run(name, func(t *testing.T) {
			d := valid(KindRemoteWrite, SignalMetrics)
			tc.change(&d)
			err := d.Validate(true)
			var refused *FieldError
			require.True(t, errors.As(err, &refused), "%v", err)
			require.Equal(t, tc.field, refused.Field)
		})
	}

	loki := valid(KindLoki, SignalLogs)
	loki.Metrics.Jobs = []string{"ceph-mgr"}
	var refused *FieldError
	require.ErrorAs(t, loki.Validate(true), &refused)
	require.Equal(t, "metrics.jobs", refused.Field)
	for field, change := range map[string]func(*Destination){
		"metrics.exclude_jobs":    func(d *Destination) { d.Metrics.ExcludeJobs = []string{"agent-self"} },
		"logs.exclude_namespaces": func(d *Destination) { d.Logs.ExcludeNamespaces = []string{strings.Repeat("n", MaxFilterEntry+1)} },
		"logs.exclude_pods":       func(d *Destination) { d.Logs.ExcludePods = []string{""} },
		"logs.exclude_containers": func(d *Destination) { d.Logs.ExcludeContainers = many(MaxFilterEntries + 1) },
	} {
		loki = valid(KindLoki, SignalLogs)
		change(&loki)
		require.ErrorAs(t, loki.Validate(true), &refused, field)
		require.Equal(t, field, refused.Field)
	}
	loki = valid(KindLoki, SignalLogs)
	loki.Logs.ExcludeNamespaces, loki.Logs.ExcludePods, loki.Logs.ExcludeContainers = []string{"kube-*"}, []string{"*-canary"}, []string{"log-collector"}
	require.NoError(t, loki.Validate(true))
	loki = valid(KindLoki, SignalLogs)
	loki.Format.Compression = "zstd"
	require.ErrorAs(t, loki.Validate(true), &refused)
	require.Equal(t, "format.compression", refused.Field)

	kept := valid(KindOTLP, SignalLogs)
	kept.Auth = Auth{Kind: AuthBearer}
	require.NoError(t, kept.Validate(false), "a change may keep the stored secret")
	require.Error(t, kept.Validate(true))
}

// TestNormalizeFillsTheDefaultsOfTheKind: the defaults a write may omit, and the fields a kind does not use.
func TestNormalizeFillsTheDefaultsOfTheKind(t *testing.T) {
	d := Destination{Name: "  Loki ", Kind: KindLoki, Endpoint: " http://loki.monitoring.svc:3100/loki/api/v1/push ",
		Auth: Auth{Kind: AuthBearer, Username: "ignored", Header: "ignored", Secret: "t"}, Format: Format{Payload: PayloadArray}}
	d.Normalize()
	require.Equal(t, "Loki", d.Name)
	require.Equal(t, "http://loki.monitoring.svc:3100/loki/api/v1/push", d.Endpoint)
	require.Equal(t, SignalLogs, d.Signal)
	require.Equal(t, Auth{Kind: AuthBearer, Secret: "t"}, d.Auth)
	require.Equal(t, Format{LogLine: LogLineRaw, Compression: CompressionGzip}, d.Format)
	require.Equal(t, Delivery{MaxItems: DefaultItems, FlushSeconds: DefaultFlush, TimeoutSeconds: DefaultTimeout}, d.Delivery)
	require.NotNil(t, d.Headers)
	require.NotNil(t, d.Labels.Drop)
	require.NoError(t, d.Validate(true))

	h := Destination{Kind: KindHTTPJSON}
	h.Normalize()
	require.Equal(t, Format{Payload: PayloadNDJSON, Compression: CompressionNone}, h.Format)
	r := Destination{Kind: KindRemoteWrite, Format: Format{Compression: CompressionGzip, LogLine: LogLineJSON}}
	r.Normalize()
	require.Equal(t, Format{}, r.Format)
	require.Equal(t, SignalMetrics, r.Signal)
}

// TestDocumentValidationIsTheAgentsGate: the agent applies only a document of its protocol whose destinations all
// pass, each with its secret and an ID of its own (criterion 20).
func TestDocumentValidationIsTheAgentsGate(t *testing.T) {
	a, b := valid(KindRemoteWrite, SignalMetrics), valid(KindLoki, SignalLogs)
	b.ID = "d2"
	require.NoError(t, NewDocument([]Destination{a, b}).Validate())
	require.NoError(t, NewDocument(nil).Validate())

	require.Error(t, Document{Protocol: "telemetry-export-v2"}.Validate())
	b.ID = a.ID
	require.Error(t, NewDocument([]Destination{a, b}).Validate(), "two destinations with one ID")
	b.ID = ""
	require.Error(t, NewDocument([]Destination{a, b}).Validate())
	b.ID = "d2"
	b.Auth = Auth{Kind: AuthBearer}
	require.Error(t, NewDocument([]Destination{a, b}).Validate(), "a document carries every secret")
	six := make([]Destination, MaxDestinations+1)
	for i := range six {
		six[i] = a
		six[i].ID = string(rune('a' + i))
	}
	require.Error(t, NewDocument(six).Validate())
}

// TestRevisionFollowsTheDocument: the revision changes with any field, the secret included, and is stable.
func TestRevisionFollowsTheDocument(t *testing.T) {
	a := valid(KindOTLP, SignalMetrics)
	a.Auth = Auth{Kind: AuthBearer, Secret: "one"}
	first := NewDocument([]Destination{a}).Revision()
	require.Len(t, first, 64)
	require.Equal(t, first, NewDocument([]Destination{a}).Revision())
	a.Auth.Secret = "two"
	require.NotEqual(t, first, NewDocument([]Destination{a}).Revision())
	require.NotEqual(t, NewDocument(nil).Revision(), first)
}

// TestOriginIsWhatACredentialIsBoundTo: scheme, host and effective port; the path is not part of it (criterion 4).
func TestOriginIsWhatACredentialIsBoundTo(t *testing.T) {
	require.Equal(t, Origin("https://Mimir.example.com/a"), Origin("https://mimir.example.com:443/b"))
	require.NotEqual(t, Origin("https://mimir.example.com/a"), Origin("http://mimir.example.com/a"))
	require.NotEqual(t, Origin("https://mimir.example.com/a"), Origin("https://mimir.example.com:8443/a"))
	require.NotEqual(t, Origin("https://mimir.example.com/a"), Origin("https://evil.example.com/a"))
}

// TestANameIsMeasuredInCharactersNotBytes: the bound is 63 characters, as the spec and the table's CHECK count
// them, whatever the alphabet takes in UTF-8 (audit 2026-11-19 API-32).
func TestANameIsMeasuredInCharactersNotBytes(t *testing.T) {
	for _, name := range []string{strings.Repeat("n", MaxNameLength), strings.Repeat("é", MaxNameLength), strings.Repeat("界", MaxNameLength)} {
		d := valid(KindLoki, SignalLogs)
		d.Name = name
		require.NoError(t, d.Validate(true), "%d characters", MaxNameLength)
	}
	d := valid(KindLoki, SignalLogs)
	d.Name = strings.Repeat("é", MaxNameLength+1)
	var fe *FieldError
	require.ErrorAs(t, d.Validate(true), &fe)
	require.Equal(t, "name", fe.Field)
}

// TestAgentNameIsAnRFC1123Label: the name an apply gives the agent is empty (keep the one it has) or the form of
// agents.name, an RFC 1123 label of at most 63 characters; the refusal never repeats the name
// (docs/specs/telemetry-export.md, criterion 42).
func TestAgentNameIsAnRFC1123Label(t *testing.T) {
	for _, name := range []string{"", "prod", "prod-east", "a1", "0", strings.Repeat("a", MaxAgentNameBytes)} {
		require.NoError(t, ValidateAgentName(name), name)
	}
	for _, name := range []string{"Prod_East", "prod_east", "-prod", "prod-", "prod east", "prod.east", "prÖd",
		strings.Repeat("a", MaxAgentNameBytes+1), "prod\n", `prod"}`} {
		err := ValidateAgentName(name)
		require.Error(t, err, name)
		require.NotContains(t, err.Error(), name, "the refusal names no value")
	}
}
