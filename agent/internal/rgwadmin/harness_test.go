package rgwadmin

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

var quietLog = log.New(io.Discard, "", 0)

const (
	testStore    = "my-store"
	testStoreNS  = "rook-ceph"
	testAgentNS  = "cefiro-storage-agent"
	testStoreUID = "0b4e3a52-7c1d-4f0e-9a43-5d2f8a1b6c77"
	canaryPrefix = "CANARY-SECRET-"
	adminAccess  = "ADMINACCESSKEY0001"
	adminSecret  = "CANARY-SECRET-ADMIN-SIGNING-KEY"
)

// ---- certificates ------------------------------------------------------------

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pool *x509.CertPool
	pem  []byte
}

func newTestCA(t testing.TB, name string) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &testCA{cert: cert, key: key, pool: pool, pem: pemOf(der)}
}

func (ca *testCA) leaf(t testing.TB, names ...string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: "gw"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		DNSNames: names, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, ca.cert, &key.PublicKey, ca.key)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func pemOf(der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

// ---- the RGW double ----------------------------------------------------------

type fakeUser struct {
	ID         string
	Display    string
	Email      string
	Suspended  int
	MaxBuckets int
	System     bool
	Admin      bool
	AccountID  string // a user of an account
	Caps       []map[string]string
	Keys       [][2]string // access, secret
	Swift      map[string]string
	Subusers   map[string]string // "uid:sub" -> reply permission
	Buckets    int
}

// fakeBucket is a bucket of the double: the gateway answers its usage, owner and
// quota on GET /admin/bucket. A nil Main is an empty bucket (no rgw.main).
type fakeBucket struct {
	Name, Owner string
	Main        *fakeUsage
	Quota       map[string]any
	ID          string // the bucket's id; canaryPrefix+"BUCKET-ID" when empty
	Lock        bool   // object_lock_enabled
	NoLockField bool   // the answer has no object_lock_enabled member
	RateLimit   map[string]any
}

type fakeUsage struct{ Size, SizeActual, Objects int64 }

// fakeTraffic is one category of one bucket in one hour of the usage log, which
// the gateway keeps under the bucket's owner.
type fakeTraffic struct {
	Owner, Bucket, Category string
	Hour                    time.Time
	Ops, Successful         uint64
	Sent, Received          uint64
}

type recorded struct {
	Method, Path string
	Query        url.Values
}

type fakeRGW struct {
	mu       sync.Mutex
	users    map[string]*fakeUser
	buckets  map[string]*fakeBucket
	ghosts   []string // names the metadata list holds that have no bucket document
	listBare bool     // the metadata list answers a bare array
	traffic  []fakeTraffic
	requests []recorded
	counter  int
	// override answers a request instead of the model: status 0 falls through.
	override func(r *http.Request) (int, string)
	// onRequest runs before the answer (to hang or count).
	onRequest func(r *http.Request)
}

func newFakeRGW() *fakeRGW {
	f := &fakeRGW{users: map[string]*fakeUser{}, buckets: map[string]*fakeBucket{}}
	f.add(&fakeUser{ID: "alice", Display: "Alice", Email: "alice@example.com", MaxBuckets: 1000,
		Keys: [][2]string{{"ALICEACCESSKEY0000001", canaryPrefix + "ALICE-1"}}})
	f.buckets["photos"] = &fakeBucket{Name: "photos", Owner: "alice", Main: &fakeUsage{Size: 10, SizeActual: 4096, Objects: 2}}
	return f
}

func (f *fakeRGW) add(u *fakeUser) *fakeUser {
	if u.Swift == nil {
		u.Swift = map[string]string{}
	}
	if u.Subusers == nil {
		u.Subusers = map[string]string{}
	}
	f.users[u.ID] = u
	return u
}

func (f *fakeRGW) seen() []recorded {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]recorded(nil), f.requests...)
}

func (f *fakeRGW) writes() []recorded {
	var out []recorded
	for _, r := range f.seen() {
		if r.Method != http.MethodGet {
			out = append(out, r)
		}
	}
	return out
}

func (u *fakeUser) doc() map[string]any {
	keys := []map[string]any{}
	for _, k := range u.Keys {
		keys = append(keys, map[string]any{"user": u.ID, "access_key": k[0], "secret_key": k[1]})
	}
	swift := []map[string]any{}
	for sub, secret := range u.Swift {
		swift = append(swift, map[string]any{"user": sub, "secret_key": secret})
	}
	subs := []map[string]any{}
	for sub, perm := range u.Subusers {
		subs = append(subs, map[string]any{"id": sub, "permissions": perm})
	}
	caps := u.Caps
	if caps == nil {
		caps = []map[string]string{}
	}
	doc := map[string]any{
		"user_id": u.ID, "display_name": u.Display, "email": u.Email, "suspended": u.Suspended, "max_buckets": u.MaxBuckets,
		"subusers": subs, "keys": keys, "swift_keys": swift, "caps": caps, "op_mask": "read, write, delete",
		"temp_url_keys": []string{canaryPrefix + "TEMPURL"}, "mfa_ids": []string{canaryPrefix + "MFA"},
		"user_quota":   map[string]any{"enabled": false, "max_size": -1, "max_objects": -1},
		"bucket_quota": map[string]any{"enabled": true, "max_size": 10 << 30, "max_objects": -1},
		"type":         "rgw",
	}
	doc["system"], doc["admin"] = u.System, u.Admin
	if u.AccountID != "" {
		doc["account_id"] = u.AccountID
	}
	return doc
}

func (f *fakeRGW) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.requests = append(f.requests, recorded{r.Method, r.URL.Path, r.URL.Query()})
	hook, override := f.onRequest, f.override
	f.mu.Unlock()
	if hook != nil {
		hook(r)
	}
	if override != nil {
		if status, body := override(r); status != 0 {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
			return
		}
	}
	f.mu.Lock()
	status, body := f.answer(r)
	f.mu.Unlock()
	if status >= 300 {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(body))
}

func gwErr(status int, code string) (int, string) {
	return status, fmt.Sprintf(`{"Code":%q,"RequestId":"tx0001","HostId":"h"}`, code)
}

func marshal(v any) (int, string) {
	b, _ := json.Marshal(v)
	return 200, string(b)
}

func (f *fakeRGW) answer(r *http.Request) (int, string) {
	q := r.URL.Query()
	switch {
	case r.URL.Path == "/admin/metadata/user":
		ids := []string{}
		for id := range f.users {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		return marshal(ids)
	case r.URL.Path == "/admin/bucket":
		return f.bucketRequest(r, q)
	case r.URL.Path == "/admin/metadata/bucket":
		return f.bucketNames(q)
	case r.URL.Path == "/admin/ratelimit":
		return f.rateLimit(r, q)
	case r.URL.Path == "/admin/usage":
		return f.usage(q)
	case r.URL.Path != "/admin/user":
		return gwErr(404, "NoSuchKey")
	case q.Has("quota"):
		return f.quota(r, q)
	case q.Has("key"):
		return f.keys(r, q)
	}
	return f.user(r, q)
}

// bucket answers GET /admin/bucket?bucket=<name> with the document RGW sends for
// a named bucket, which holds fields (owner, ids, marker) the projection drops.
func (f *fakeRGW) bucket(q url.Values) (int, string) {
	b := f.buckets[q.Get("bucket")]
	if b == nil {
		return gwErr(404, "NoSuchBucket")
	}
	usage := map[string]any{}
	if b.Main != nil {
		usage["rgw.main"] = map[string]any{"size": b.Main.Size, "size_actual": b.Main.SizeActual, "size_utilized": b.Main.Size,
			"size_kb": b.Main.Size / 1024, "size_kb_actual": b.Main.SizeActual / 1024, "size_kb_utilized": b.Main.Size / 1024, "num_objects": b.Main.Objects}
	}
	quota := b.Quota
	if quota == nil {
		quota = map[string]any{"enabled": false, "check_on_raw": false, "max_size": -1, "max_size_kb": 0, "max_objects": -1}
	}
	doc := map[string]any{"bucket": b.Name, "owner": b.Owner, "id": b.id(), "marker": canaryPrefix + "MARKER",
		"zonegroup": "zg", "usage": usage, "bucket_quota": quota}
	if !b.NoLockField {
		doc["object_lock_enabled"] = b.Lock
	}
	return marshal(doc)
}

func (b *fakeBucket) id() string {
	if b.ID != "" {
		return b.ID
	}
	return canaryPrefix + "BUCKET-ID"
}

// bucketRequest answers /admin/bucket: the read, the quota (PUT with quota), the link (PUT with bucket-id) and the
// removal (DELETE) of one bucket, as far as the tests need.
func (f *fakeRGW) bucketRequest(r *http.Request, q url.Values) (int, string) {
	b := f.buckets[q.Get("bucket")]
	switch {
	case r.Method == http.MethodGet:
		return f.bucket(q)
	case b == nil:
		return gwErr(404, "NoSuchBucket")
	case r.Method == http.MethodPut && q.Has("quota"):
		b.Quota = map[string]any{"enabled": q.Get("enabled") == "true", "max_size": q.Get("max-size"), "max_objects": q.Get("max-objects"), "uid": q.Get("uid")}
		return 200, ""
	case r.Method == http.MethodPut:
		if q.Get("bucket-id") != b.id() || f.users[q.Get("uid")] == nil {
			return gwErr(500, "BucketLinkFailed")
		}
		b.Owner = q.Get("uid")
		return 200, ""
	case r.Method == http.MethodDelete:
		if q.Get("purge-objects") != "true" && b.Main != nil && b.Main.Objects > 0 {
			return gwErr(409, "BucketNotEmpty")
		}
		delete(f.buckets, b.Name)
		return 200, ""
	}
	return gwErr(405, "MethodNotAllowed")
}

// bucketNames answers GET /admin/metadata/bucket: the names of the buckets and the ghosts, sorted, in pages of
// max-entries from the marker, as RGW answers a list with max-entries, or as a bare array when listBare.
func (f *fakeRGW) bucketNames(q url.Values) (int, string) {
	names := append([]string(nil), f.ghosts...)
	for n := range f.buckets {
		names = append(names, n)
	}
	sort.Strings(names)
	if f.listBare {
		return marshal(names)
	}
	start := 0
	if m := q.Get("marker"); m != "" {
		start = sort.SearchStrings(names, m)
		if start < len(names) && names[start] == m {
			start++
		}
	}
	size := 1000
	if n := q.Get("max-entries"); n != "" {
		fmt.Sscan(n, &size)
	}
	end := min(start+size, len(names))
	page := append([]string{}, names[start:end]...) // RGW sends [] for an empty page, never null
	marker := ""
	if len(page) > 0 {
		marker = page[len(page)-1]
	}
	return marshal(map[string]any{"keys": page, "truncated": end < len(names), "count": len(page), "marker": marker})
}

// rateLimit answers /admin/ratelimit for the bucket scope with the document RGW sends, which holds members the
// projection drops (the list and delete limits).
func (f *fakeRGW) rateLimit(r *http.Request, q url.Values) (int, string) {
	b := f.buckets[q.Get("bucket")]
	if q.Get("ratelimit-scope") != "bucket" || b == nil {
		return gwErr(404, "NoSuchBucket")
	}
	if r.Method == http.MethodPost {
		b.RateLimit = map[string]any{"max_read_ops": q.Get("max-read-ops"), "max_write_ops": q.Get("max-write-ops"),
			"max_read_bytes": q.Get("max-read-bytes"), "max_write_bytes": q.Get("max-write-bytes"), "enabled": q.Get("enabled") == "true"}
		return 200, ""
	}
	limit := map[string]any{"max_read_ops": 0, "max_write_ops": 0, "max_read_bytes": 0, "max_write_bytes": 0, "enabled": false}
	for k, v := range b.RateLimit {
		limit[k] = v
	}
	limit["max_list_ops"] = 77
	limit["max_delete_ops"] = 88
	limit["canary"] = canaryPrefix + "RATELIMIT"
	return marshal(map[string]any{"bucket_ratelimit": limit})
}

// usage answers GET /admin/usage?uid= with every entry of the owner, whatever
// the window: the gateway's own filtering is not modelled, so the agent's is
// what the tests see. Entries come grouped by hour, with the user and the
// categories the projection drops.
func (f *fakeRGW) usage(q url.Values) (int, string) {
	type cat struct {
		Category      string `json:"category"`
		BytesSent     uint64 `json:"bytes_sent"`
		BytesReceived uint64 `json:"bytes_received"`
		Ops           uint64 `json:"ops"`
		SuccessfulOps uint64 `json:"successful_ops"`
	}
	type bkt struct {
		Bucket     string `json:"bucket"`
		Time       string `json:"time"`
		Epoch      int64  `json:"epoch"`
		Owner      string `json:"owner"`
		Categories []cat  `json:"categories"`
	}
	var buckets []*bkt
	byKey := map[string]*bkt{}
	for _, t := range f.traffic {
		if t.Owner != q.Get("uid") {
			continue
		}
		k := t.Bucket + "|" + t.Hour.String()
		b := byKey[k]
		if b == nil {
			b = &bkt{Bucket: t.Bucket, Time: t.Hour.UTC().Format("2006-01-02 15:04:05.000000") + "Z", Epoch: t.Hour.Unix(), Owner: t.Owner}
			byKey[k] = b
			buckets = append(buckets, b)
		}
		b.Categories = append(b.Categories, cat{t.Category, t.Sent, t.Received, t.Ops, t.Successful})
	}
	entries := []any{}
	if len(buckets) > 0 {
		entries = append(entries, map[string]any{"user": q.Get("uid"), "buckets": buckets})
	}
	return marshal(map[string]any{"entries": entries, "summary": []any{}})
}

func (f *fakeRGW) quota(r *http.Request, q url.Values) (int, string) {
	u := f.users[q.Get("uid")]
	if u == nil {
		return gwErr(404, "NoSuchUser")
	}
	if r.Method == http.MethodGet {
		return marshal(map[string]any{"enabled": q.Get("quota-type") == "bucket", "max_size": -1, "max_objects": -1})
	}
	return 200, ""
}

func (f *fakeRGW) keys(r *http.Request, q url.Values) (int, string) {
	u := f.users[q.Get("uid")]
	if u == nil {
		return gwErr(404, "NoSuchUser")
	}
	f.counter++
	switch {
	case r.Method == http.MethodPut && q.Get("key-type") == "swift":
		sub := q.Get("subuser")
		u.Swift[sub] = fmt.Sprintf("%sSWIFT-%d", canaryPrefix, f.counter)
		ring := []map[string]any{}
		for s, secret := range u.Swift {
			ring = append(ring, map[string]any{"user": s, "secret_key": secret})
		}
		return marshal(ring)
	case r.Method == http.MethodPut:
		u.Keys = append(u.Keys, [2]string{fmt.Sprintf("NEWACCESSKEY%08d", f.counter), fmt.Sprintf("%sNEW-%d", canaryPrefix, f.counter)})
		ring := []map[string]any{}
		for _, k := range u.Keys {
			ring = append(ring, map[string]any{"user": u.ID, "access_key": k[0], "secret_key": k[1]})
		}
		return marshal(ring)
	case r.Method == http.MethodDelete:
		for i, k := range u.Keys {
			if k[0] == q.Get("access-key") {
				u.Keys = append(u.Keys[:i], u.Keys[i+1:]...)
				return 200, ""
			}
		}
		return gwErr(403, "InvalidAccessKeyId")
	}
	return gwErr(405, "MethodNotAllowed")
}

func (f *fakeRGW) user(r *http.Request, q url.Values) (int, string) {
	uid := q.Get("uid")
	u := f.users[uid]
	switch r.Method {
	case http.MethodGet:
		if u == nil {
			return gwErr(404, "NoSuchUser")
		}
		return marshal(u.doc())
	case http.MethodPut:
		return f.putUser(q, u)
	case http.MethodPost:
		return f.postUser(q, u)
	case http.MethodDelete:
		return f.deleteUser(q, u)
	}
	return gwErr(405, "MethodNotAllowed")
}

func (f *fakeRGW) putUser(q url.Values, u *fakeUser) (int, string) {
	if sub := q.Get("subuser"); sub != "" {
		if u == nil {
			return gwErr(404, "NoSuchUser")
		}
		if _, exists := u.Subusers[sub]; exists {
			return gwErr(409, "SubuserExists")
		}
		u.Subusers[sub] = q.Get("access")
		return 200, "[]"
	}
	if u != nil {
		return gwErr(409, "UserAlreadyExists")
	}
	nu := &fakeUser{ID: q.Get("uid"), Display: q.Get("display-name"), Email: q.Get("email"), MaxBuckets: 1000}
	f.counter++
	if q.Get("generate-key") != "false" {
		nu.Keys = [][2]string{{fmt.Sprintf("CREATEDKEY%08d", f.counter), fmt.Sprintf("%sCREATED-%d", canaryPrefix, f.counter)}}
	}
	f.add(nu)
	return marshal(nu.doc())
}

func (f *fakeRGW) postUser(q url.Values, u *fakeUser) (int, string) {
	if u == nil {
		return gwErr(404, "NoSuchUser")
	}
	if sub := q.Get("subuser"); sub != "" {
		if _, ok := u.Subusers[sub]; !ok {
			return gwErr(404, "NoSuchSubUser")
		}
		u.Subusers[sub] = q.Get("access")
		return 200, "[]"
	}
	if v := q.Get("display-name"); v != "" {
		u.Display = v
	}
	if v := q.Get("email"); v != "" {
		u.Email = v
	}
	if v := q.Get("suspended"); v != "" {
		u.Suspended = map[bool]int{true: 1}[v == "1" || v == "true"]
	}
	return marshal(u.doc())
}

func (f *fakeRGW) deleteUser(q url.Values, u *fakeUser) (int, string) {
	if u == nil {
		return gwErr(404, "NoSuchUser")
	}
	if sub := q.Get("subuser"); sub != "" {
		if _, ok := u.Subusers[sub]; !ok {
			return gwErr(404, "NoSuchSubUser")
		}
		delete(u.Subusers, sub)
		delete(u.Swift, sub)
		return 200, ""
	}
	if u.Buckets > 0 && q.Get("purge-data") == "" {
		return gwErr(409, "BucketAlreadyExists")
	}
	delete(f.users, u.ID)
	return 200, ""
}

// ---- Kubernetes double -------------------------------------------------------

type fakeKube struct {
	mu          sync.Mutex
	objects     map[string][]unstructured.Unstructured // by kind
	secrets     map[string]map[string][]byte           // "ns/name"
	secretGets  []string
	listErr     map[string]error
	secretError error
}

func newFakeKube() *fakeKube {
	return &fakeKube{objects: map[string][]unstructured.Unstructured{}, secrets: map[string]map[string][]byte{}, listErr: map[string]error{}}
}

func (k *fakeKube) List(_ context.Context, gvk schema.GroupVersionKind, namespace, selector string) ([]unstructured.Unstructured, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if err := k.listErr[gvk.Kind]; err != nil {
		return nil, err
	}
	name := strings.TrimPrefix(selector, "metadata.name=")
	var out []unstructured.Unstructured
	for _, o := range k.objects[gvk.Kind] {
		if namespace != "" && o.GetNamespace() != namespace {
			continue
		}
		if selector != "" && o.GetName() != name {
			continue
		}
		out = append(out, *o.DeepCopy())
	}
	return out, nil
}

func (k *fakeKube) GetSecret(_ context.Context, namespace, name string) (map[string][]byte, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.secretGets = append(k.secretGets, namespace+"/"+name)
	if k.secretError != nil {
		return nil, k.secretError
	}
	data, ok := k.secrets[namespace+"/"+name]
	if !ok {
		return nil, errors.New("not found")
	}
	return data, nil
}

func obj(apiVersion, kind, ns, name string, spec map[string]any) unstructured.Unstructured {
	o := unstructured.Unstructured{Object: map[string]any{"apiVersion": apiVersion, "kind": kind,
		"metadata": map[string]any{"name": name, "namespace": ns}, "spec": spec}}
	return o
}

// storeObject is the live store as Rook stores it: sharedPools naming no pool
// and a zone with no name, which Rook writes back on every dedicated store
// (docs/specs/object-storage.md, criteria 52 and 241), then extra's keys.
func storeObject(uid string, securePort any, secureEndpoint string, extra map[string]any) unstructured.Unstructured {
	gateway := map[string]any{"instances": int64(1), "port": int64(80)}
	if securePort != nil {
		gateway["securePort"] = securePort
	}
	spec := map[string]any{"gateway": gateway, "sharedPools": map[string]any{"preserveRadosNamespaceDataOnDelete": false}, "zone": map[string]any{"name": ""}}
	for k, v := range extra {
		spec[k] = v
	}
	o := obj("ceph.rook.io/v1", "CephObjectStore", testStoreNS, testStore, spec)
	o.SetUID(types.UID(uid))
	if secureEndpoint != "" {
		o.Object["status"] = map[string]any{"info": map[string]any{"secureEndpoint": secureEndpoint}}
	}
	return o
}

func adminUserObject(store, clusterNS string) unstructured.Unstructured {
	return obj("ceph.rook.io/v1", "CephObjectStoreUser", testAgentNS, api.AdminUserName(testStore),
		map[string]any{"store": store, "clusterNamespace": clusterNS})
}

// ---- environment -------------------------------------------------------------

type env struct {
	t      testing.TB
	exec   *Executor
	rgw    *fakeRGW
	kube   *fakeKube
	server *httptest.Server
	ca     *testCA
	cfg    Config
	dialed []string
	dialMu sync.Mutex
}

type envOption func(*env, *Config)

// newEnv wires an executor to a TLS gateway double whose certificate is valid
// for the store's Service name and signed by a CA the executor trusts.
func newEnv(t testing.TB, opts ...envOption) *env {
	t.Helper()
	e := &env{t: t, rgw: newFakeRGW(), kube: newFakeKube(), ca: newTestCA(t, "test-ca")}
	e.server = httptest.NewUnstartedServer(e.rgw)
	e.server.TLS = &tls.Config{Certificates: []tls.Certificate{e.ca.leaf(t, "rook-ceph-rgw-my-store.rook-ceph.svc")}}
	e.server.Config.ErrorLog = quietLog
	e.server.StartTLS()
	t.Cleanup(e.server.Close)
	e.kube.objects["CephObjectStore"] = []unstructured.Unstructured{storeObject(testStoreUID, int64(443), "https://rook-ceph-rgw-my-store.rook-ceph.svc:443", nil)}
	e.kube.objects["CephObjectStoreUser"] = []unstructured.Unstructured{adminUserObject(testStore, testStoreNS)}
	e.kube.secrets[testAgentNS+"/"+api.AdminSecretName(testStore)] = map[string][]byte{"AccessKey": []byte(adminAccess), "SecretKey": []byte(adminSecret), "Endpoint": []byte("http://elsewhere.invalid")}
	e.cfg = Config{Enabled: true, AgentNamespace: testAgentNS, Roots: e.ca.pool, Kube: e.kube,
		Dial: func(ctx context.Context, network, addr string) (net.Conn, error) {
			e.dialMu.Lock()
			e.dialed = append(e.dialed, addr)
			e.dialMu.Unlock()
			return (&net.Dialer{}).DialContext(ctx, network, e.server.Listener.Addr().String())
		}}
	for _, o := range opts {
		o(e, &e.cfg)
	}
	e.exec = New(e.cfg)
	return e
}

func baseArgs(kv ...string) map[string]string {
	m := map[string]string{api.ArgStore: testStore, api.ArgStoreUID: testStoreUID}
	for i := 0; i+1 < len(kv); i += 2 {
		m[kv[i]] = kv[i+1]
	}
	return m
}

// run executes an operation against the double and decodes the result.
func (e *env) run(op string, kv ...string) (api.Result, error) {
	e.t.Helper()
	out, status, err := e.exec.Execute(context.Background(), testStoreNS, op, baseArgs(kv...))
	if err != nil {
		code, ok := CodeOf(err)
		require.True(e.t, ok)
		require.Equal(e.t, api.Status(code), status)
		if !api.IsBucketWrite(op) {
			require.Empty(e.t, out, "a failure returns no output")
			return api.Result{}, err
		}
		// A bucket write that failed after its guard read carries what the read saw, and nothing else.
		var res api.Result
		if out != "" {
			require.NoError(e.t, json.Unmarshal([]byte(out), &res))
			require.Nil(e.t, res.BucketList)
			require.Nil(e.t, res.RateLimit)
		}
		return res, err
	}
	var res api.Result
	require.NoError(e.t, json.Unmarshal([]byte(out), &res))
	return res, nil
}

func wantCode(t *testing.T, err error, want api.Code) {
	t.Helper()
	code, ok := CodeOf(err)
	require.True(t, ok, "not a coded error: %v", err)
	require.Equal(t, want, code)
}

// argsFor is a valid argument map of op against user uid (alice by default).
func argsFor(op, uid string) map[string]string {
	extra := map[string][]string{
		api.OpUserList:       nil,
		api.OpMultisiteGet:   nil,
		api.OpBucketStats:    {"bucket", "photos"},
		api.OpBucketTraffic:  {"bucket", "photos"},
		api.OpUserInfo:       {"uid", uid},
		api.OpUserQuotaGet:   {"uid", uid},
		api.OpUserCreate:     {"uid", uid, "display_name", "Display"},
		api.OpUserModify:     {"uid", uid, "suspended", "true"},
		api.OpUserRemove:     {"uid", uid},
		api.OpKeyCreate:      {"uid", uid},
		api.OpKeyRemove:      {"uid", uid, "access_key", "ALICEACCESSKEY0000001"},
		api.OpSubuserCreate:  {"uid", uid, "subuser", "swift", "access", "readwrite"},
		api.OpSubuserModify:  {"uid", uid, "subuser", "swift", "access", "full"},
		api.OpSubuserRemove:  {"uid", uid, "subuser", "swift"},
		api.OpSwiftKeyCreate: {"uid", uid, "subuser", "swift"},
		api.OpUserQuotaSet:   {"uid", uid, "scope", "user", "enabled", "true", "max_size", "-1", "max_objects", "-1"},

		api.OpBucketList:         nil,
		api.OpBucketRateLimitGet: {"bucket", "photos"},
		api.OpBucketQuotaSet:     {"bucket", "photos", "enabled", "true", "max_size", "-1", "max_objects", "-1"},
		api.OpBucketRateLimitSet: {"bucket", "photos", "enabled", "true", "max_read_ops", "10", "max_write_ops", "20", "max_read_bytes", "30", "max_write_bytes", "40"},
		api.OpBucketLink:         {"bucket", "photos", "uid", uid},
		api.OpBucketRemove:       {"bucket", "photos", "purge_objects", "true"},
	}[op]
	return baseArgs(extra...)
}

func (e *env) exec1(op, uid string) (string, string, error) {
	return e.exec.Execute(context.Background(), testStoreNS, op, argsFor(op, uid))
}

// pause holds a request for d: a gateway that is slow, without a bare sleep. A client that gives up first gets
// no answer and the double changes nothing, as with a gateway that hangs. Answering then would race the client:
// closing a TLS connection sends close_notify before the socket closes, so an answer written on that signal can
// still be read, and the call that timed out would return a success.
func pause(r *http.Request, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-r.Context().Done():
		panic(http.ErrAbortHandler)
	}
}
