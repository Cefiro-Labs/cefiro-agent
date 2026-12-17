package telemetryexport

import (
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/usererror"
)

// FieldError is a refusal of one field of a destination (criterion 10).
type FieldError struct {
	Field   string
	Message string
}

func (e *FieldError) Error() string { return e.Field + ": " + e.Message }

// Unwrap makes the refusal a public message: its text is ours, and names no value of the input.
func (e *FieldError) Unwrap() error { return usererror.New(e.Error()) }

func fieldError(field, format string, args ...any) error {
	return &FieldError{Field: field, Message: fmt.Sprintf(format, args...)}
}

var (
	labelName = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)
	// agentName is the form of agents.name (migration 056): an RFC 1123 label.
	agentName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)
	// refusedHeaders are the headers the exporter sets itself.
	refusedHeaders = map[string]bool{"host": true, "content-length": true, "content-type": true, "content-encoding": true, "transfer-encoding": true}
)

// Normalize trims a destination and fills the defaults of its kind, so two writes that mean the same store the
// same: nil lists and maps become empty, the format fields a kind does not use are cleared.
func (d *Destination) Normalize() {
	d.Name = strings.TrimSpace(d.Name)
	d.Endpoint = strings.TrimSpace(d.Endpoint)
	d.Auth.Kind = strings.TrimSpace(d.Auth.Kind)
	if d.Auth.Kind == "" {
		d.Auth.Kind = AuthNone
	}
	d.Auth.Username = strings.TrimSpace(d.Auth.Username)
	d.Auth.Header = strings.TrimSpace(d.Auth.Header)
	switch d.Auth.Kind {
	case AuthNone:
		d.Auth = Auth{Kind: AuthNone}
	case AuthBasic:
		d.Auth.Header = ""
	case AuthBearer:
		d.Auth.Username, d.Auth.Header = "", ""
	case AuthHeader:
		d.Auth.Username = ""
	}
	if d.Signal == "" {
		switch d.Kind {
		case KindRemoteWrite:
			d.Signal = SignalMetrics
		case KindLoki, KindHTTPJSON:
			d.Signal = SignalLogs
		}
	}
	if d.Headers == nil {
		d.Headers = map[string]string{}
	}
	if d.Labels.Rename == nil {
		d.Labels.Rename = map[string]string{}
	}
	if d.Labels.Add == nil {
		d.Labels.Add = map[string]string{}
	}
	for _, list := range []*[]string{&d.Labels.Drop, &d.Metrics.Include, &d.Metrics.Exclude, &d.Metrics.Jobs, &d.Metrics.ExcludeJobs,
		&d.Logs.Namespaces, &d.Logs.Pods, &d.Logs.Containers, &d.Logs.Contains, &d.Logs.Excludes,
		&d.Logs.ExcludeNamespaces, &d.Logs.ExcludePods, &d.Logs.ExcludeContainers} {
		if *list == nil {
			*list = []string{}
		}
	}
	d.TLS.CABundle = strings.TrimSpace(d.TLS.CABundle)
	if d.Kind != KindLoki {
		d.Format.LogLine = ""
	} else if d.Format.LogLine == "" {
		d.Format.LogLine = LogLineRaw
	}
	if d.Kind != KindHTTPJSON {
		d.Format.Payload = ""
	} else if d.Format.Payload == "" {
		d.Format.Payload = PayloadNDJSON
	}
	switch {
	case d.Kind == KindRemoteWrite:
		d.Format.Compression = ""
	case d.Format.Compression == "" && d.Kind == KindHTTPJSON:
		d.Format.Compression = CompressionNone
	case d.Format.Compression == "":
		d.Format.Compression = CompressionGzip
	}
	if d.Delivery.MaxItems == 0 {
		d.Delivery.MaxItems = DefaultItems
	}
	if d.Delivery.FlushSeconds == 0 {
		d.Delivery.FlushSeconds = DefaultFlush
	}
	if d.Delivery.TimeoutSeconds == 0 {
		d.Delivery.TimeoutSeconds = DefaultTimeout
	}
}

// Validate checks a normalized destination against the spec's bounds (criterion 10). needSecret says whether an
// authentication other than none must carry its secret: true for a document and a new destination, false for a
// change that keeps the stored one.
func (d Destination) Validate(needSecret bool) error {
	if d.Name == "" || utf8.RuneCountInString(d.Name) > MaxNameLength || strings.IndexFunc(d.Name, unicode.IsControl) >= 0 {
		return fieldError("name", "must have 1 to %d characters and no control characters", MaxNameLength)
	}
	if err := d.validateKind(); err != nil {
		return err
	}
	if err := ValidateEndpoint(d.Endpoint); err != nil {
		return err
	}
	if err := d.validateAuth(needSecret); err != nil {
		return err
	}
	if err := d.validateTransport(); err != nil {
		return err
	}
	if err := d.validateLabels(); err != nil {
		return err
	}
	if err := d.validateFilters(); err != nil {
		return err
	}
	return d.validateFormat()
}

func (d Destination) validateKind() error {
	switch d.Kind {
	case KindRemoteWrite:
		if d.Signal != SignalMetrics {
			return fieldError("signal", "%s carries metrics only", d.Kind)
		}
	case KindLoki, KindHTTPJSON:
		if d.Signal != SignalLogs {
			return fieldError("signal", "%s carries logs only", d.Kind)
		}
	case KindOTLP:
		if d.Signal != SignalMetrics && d.Signal != SignalLogs {
			return fieldError("signal", "must be metrics or logs")
		}
	default:
		return fieldError("kind", "must be one of %s, %s, %s, %s", KindRemoteWrite, KindOTLP, KindLoki, KindHTTPJSON)
	}
	return nil
}

// ValidateEndpoint checks an endpoint against D12: http or https, a host, an optional port and path, no userinfo,
// query or fragment, and no address the exporter refuses to dial.
func ValidateEndpoint(endpoint string) error {
	if endpoint == "" || len(endpoint) > MaxEndpointBytes {
		return fieldError("endpoint", "must have 1 to %d bytes", MaxEndpointBytes)
	}
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.Opaque != "" {
		return fieldError("endpoint", "must be an http or https URL with a host")
	}
	if u.User != nil {
		return fieldError("endpoint", "must not carry a user or a password; use the authentication")
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(endpoint, "#") {
		return fieldError("endpoint", "must not carry a query or a fragment")
	}
	host := strings.ToLower(u.Hostname())
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return fieldError("endpoint", "must not be the agent's own loopback")
	}
	if ip := net.ParseIP(host); ip != nil && RefusedAddress(ip) {
		return fieldError("endpoint", "must not be a loopback, link-local, unspecified or multicast address")
	}
	return nil
}

// RefusedAddress reports whether the exporter refuses to dial ip (criterion 33).
func RefusedAddress(ip net.IP) bool {
	return ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified() || ip.IsMulticast() || ip.IsInterfaceLocalMulticast()
}

// Origin is the scheme, host and effective port of a valid endpoint: what a stored credential is bound to
// (criterion 4).
func Origin(endpoint string) string {
	u, err := url.Parse(endpoint)
	if err != nil {
		return ""
	}
	port := u.Port()
	if port == "" {
		port = "80"
		if u.Scheme == "https" {
			port = "443"
		}
	}
	return strings.ToLower(u.Scheme) + "://" + strings.ToLower(u.Hostname()) + ":" + port
}

func httpToken(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r > unicode.MaxASCII {
			return false
		}
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) && !strings.ContainsRune("!#$%&'*+-.^_`|~", r) {
			return false
		}
	}
	return true
}

func headerValue(s string) bool {
	if s == "" || len(s) > MaxHeaderValue {
		return false
	}
	for _, r := range s {
		if r == unicode.ReplacementChar || (unicode.IsControl(r) && r != '\t') {
			return false
		}
	}
	return true
}

func (d Destination) validateAuth(needSecret bool) error {
	a := d.Auth
	if len(a.Secret) > MaxSecretBytes || strings.ContainsAny(a.Secret, "\r\n\x00") {
		return fieldError("auth.secret", "must have at most %d bytes and no line break", MaxSecretBytes)
	}
	switch a.Kind {
	case AuthNone:
		if a.Secret != "" {
			return fieldError("auth.secret", "must be empty without authentication")
		}
		return nil
	case AuthBasic:
		if a.Username == "" || len(a.Username) > MaxUsernameBytes || strings.ContainsAny(a.Username, ":\r\n\x00") {
			return fieldError("auth.username", "must have 1 to %d bytes and no colon", MaxUsernameBytes)
		}
	case AuthBearer:
	case AuthHeader:
		if len(a.Header) > MaxUsernameBytes || !httpToken(a.Header) || refusedHeaders[strings.ToLower(a.Header)] {
			return fieldError("auth.header", "must be a header name the exporter does not set itself")
		}
	default:
		return fieldError("auth.kind", "must be one of %s, %s, %s, %s", AuthNone, AuthBasic, AuthBearer, AuthHeader)
	}
	if needSecret && a.Secret == "" {
		return fieldError("auth.secret", "is required")
	}
	return nil
}

func (d Destination) validateTransport() error {
	if len(d.Headers) > MaxHeaders {
		return fieldError("headers", "must have at most %d entries", MaxHeaders)
	}
	seen := map[string]bool{}
	for name, value := range d.Headers {
		lower := strings.ToLower(name)
		if len(name) > MaxUsernameBytes || !httpToken(name) || refusedHeaders[lower] || lower == "authorization" || seen[lower] ||
			(d.Auth.Kind == AuthHeader && lower == strings.ToLower(d.Auth.Header)) {
			return fieldError("headers", "%q is not a header a destination may set once", name)
		}
		seen[lower] = true
		if !headerValue(value) {
			return fieldError("headers", "the value of %q must have 1 to %d bytes and no control character", name, MaxHeaderValue)
		}
	}
	if d.TLS.CABundle != "" {
		if len(d.TLS.CABundle) > MaxCABundleBytes {
			return fieldError("tls.ca_bundle", "must have at most %d bytes", MaxCABundleBytes)
		}
		if !hasCertificate([]byte(d.TLS.CABundle)) {
			return fieldError("tls.ca_bundle", "must hold at least one PEM certificate")
		}
	}
	if d.Delivery.MaxItems < MinItems || d.Delivery.MaxItems > MaxItems {
		return fieldError("delivery.max_items", "must be between %d and %d", MinItems, MaxItems)
	}
	if d.Delivery.FlushSeconds < MinSeconds || d.Delivery.FlushSeconds > MaxSeconds {
		return fieldError("delivery.flush_seconds", "must be between %d and %d", MinSeconds, MaxSeconds)
	}
	if d.Delivery.TimeoutSeconds < MinSeconds || d.Delivery.TimeoutSeconds > MaxSeconds {
		return fieldError("delivery.timeout_seconds", "must be between %d and %d", MinSeconds, MaxSeconds)
	}
	return nil
}

// hasCertificate reports whether every PEM block of the bundle is a certificate that parses, and there is one.
func hasCertificate(bundle []byte) bool {
	found := false
	for {
		var block *pem.Block
		block, bundle = pem.Decode(bundle)
		if block == nil {
			return found && len(strings.TrimSpace(string(bundle))) == 0
		}
		if block.Type != "CERTIFICATE" {
			return false
		}
		if _, err := x509.ParseCertificate(block.Bytes); err != nil {
			return false
		}
		found = true
	}
}

func (d Destination) validateLabels() error {
	l := d.Labels
	if len(l.Drop) > MaxDroppedLabels || len(l.Rename) > MaxRenamedLabels || len(l.Add) > MaxAddedLabels {
		return fieldError("labels", "must drop at most %d, rename at most %d and add at most %d labels", MaxDroppedLabels, MaxRenamedLabels, MaxAddedLabels)
	}
	name := func(field, s string) error {
		if s == NameLabel || len(s) > MaxFilterEntry || !labelName.MatchString(s) {
			return fieldError(field, "%q is not a label name a destination may change", s)
		}
		return nil
	}
	for _, s := range l.Drop {
		if err := name("labels.drop", s); err != nil {
			return err
		}
	}
	targets := map[string]bool{}
	for from, to := range l.Rename {
		if err := name("labels.rename", from); err != nil {
			return err
		}
		if err := name("labels.rename", to); err != nil {
			return err
		}
		if targets[to] {
			return fieldError("labels.rename", "two labels are renamed to %q", to)
		}
		targets[to] = true
	}
	for key, value := range l.Add {
		if err := name("labels.add", key); err != nil {
			return err
		}
		if value == "" || len(value) > MaxLabelValue || strings.IndexFunc(value, unicode.IsControl) >= 0 || strings.ContainsRune(value, unicode.ReplacementChar) {
			return fieldError("labels.add", "the value of %q must have 1 to %d bytes and no control character", key, MaxLabelValue)
		}
	}
	return nil
}

func filterList(field string, list []string) error {
	if len(list) > MaxFilterEntries {
		return fieldError(field, "must have at most %d entries", MaxFilterEntries)
	}
	for _, s := range list {
		if s == "" || len(s) > MaxFilterEntry || strings.IndexFunc(s, unicode.IsControl) >= 0 {
			return fieldError(field, "each entry must have 1 to %d bytes and no control character", MaxFilterEntry)
		}
	}
	return nil
}

func (d Destination) validateFilters() error {
	metrics := map[string][]string{"metrics.include": d.Metrics.Include, "metrics.exclude": d.Metrics.Exclude, "metrics.jobs": d.Metrics.Jobs,
		"metrics.exclude_jobs": d.Metrics.ExcludeJobs}
	logs := map[string][]string{"logs.namespaces": d.Logs.Namespaces, "logs.pods": d.Logs.Pods, "logs.containers": d.Logs.Containers,
		"logs.contains": d.Logs.Contains, "logs.excludes": d.Logs.Excludes, "logs.exclude_namespaces": d.Logs.ExcludeNamespaces,
		"logs.exclude_pods": d.Logs.ExcludePods, "logs.exclude_containers": d.Logs.ExcludeContainers}
	used, unused, other := metrics, logs, SignalLogs
	if d.Signal == SignalLogs {
		used, unused, other = logs, metrics, SignalMetrics
	}
	for field, list := range unused {
		if len(list) > 0 {
			return fieldError(field, "is a filter of %s destinations", other)
		}
	}
	for field, list := range used {
		if err := filterList(field, list); err != nil {
			return err
		}
	}
	return nil
}

func (d Destination) validateFormat() error {
	f := d.Format
	oneOf := func(field, value string, allowed ...string) error {
		for _, a := range allowed {
			if value == a {
				return nil
			}
		}
		return fieldError(field, "must be one of %s", strings.Join(allowed, ", "))
	}
	if d.Kind == KindLoki {
		if err := oneOf("format.log_line", f.LogLine, LogLineRaw, LogLineJSON); err != nil {
			return err
		}
	} else if f.LogLine != "" {
		return fieldError("format.log_line", "is a format of %s destinations", KindLoki)
	}
	if d.Kind == KindHTTPJSON {
		if err := oneOf("format.payload", f.Payload, PayloadNDJSON, PayloadArray); err != nil {
			return err
		}
	} else if f.Payload != "" {
		return fieldError("format.payload", "is a format of %s destinations", KindHTTPJSON)
	}
	if d.Kind == KindRemoteWrite {
		if f.Compression != "" {
			return fieldError("format.compression", "%s is always snappy", KindRemoteWrite)
		}
		return nil
	}
	return oneOf("format.compression", f.Compression, CompressionNone, CompressionGzip)
}

// Validate checks a document as the agent applies it (criterion 20): the protocol, at most MaxDestinations, every
// destination normalized and valid with its secret, and no two with one ID.
func (d Document) Validate() error {
	if d.Protocol != Capability {
		return fmt.Errorf("unsupported telemetry export protocol %q", d.Protocol)
	}
	if len(d.Destinations) > MaxDestinations {
		return fmt.Errorf("a document holds at most %d destinations", MaxDestinations)
	}
	ids := map[string]bool{}
	for _, destination := range d.Destinations {
		if destination.ID == "" || ids[destination.ID] {
			return fmt.Errorf("destination %q has no ID of its own", destination.Name)
		}
		ids[destination.ID] = true
		normalized := destination
		normalized.Normalize()
		if err := normalized.Validate(true); err != nil {
			return fmt.Errorf("destination %q: %w", destination.Name, err)
		}
	}
	return nil
}

// ValidateAgentName checks the name an apply gives the agent (D16): empty (the API did not name it, which keeps the
// name the agent has) or an RFC 1123 label of at most MaxAgentNameBytes, the form of agents.name. The error never
// repeats the name.
func ValidateAgentName(name string) error {
	if name == "" {
		return nil
	}
	if len(name) > MaxAgentNameBytes || !agentName.MatchString(name) {
		return fmt.Errorf("the agent name is not an RFC 1123 label of at most %d characters", MaxAgentNameBytes)
	}
	return nil
}
