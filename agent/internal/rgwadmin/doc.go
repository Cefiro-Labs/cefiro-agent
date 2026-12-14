// Package rgwadmin is the agent's executor of the RADOS Gateway Admin Ops API:
// the fourteen rgw_ operations of api/pkg/rgwadmin, run through go-ceph's
// rgw/admin client against the store's own Service over verified HTTPS, signed
// by the Secret Rook writes for the store's admin operations user
// (docs/specs/rgw-admin-operations.md).
//
// Every failure leaves the package as an *Error: a refusal code whose fixed text
// is the only thing that reaches the API. go-ceph's error text embeds whole
// response bodies (secrets included), so it is never returned, logged or wrapped.
package rgwadmin
