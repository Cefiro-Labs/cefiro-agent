package mirroring

import (
	"crypto/ecdh"
	"crypto/hpke"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
)

// The seal (D6): HPKE (RFC 9180) base mode with DHKEM(X25519, HKDF-SHA256),
// HKDF-SHA256 and ChaCha20-Poly1305. The destination agent makes a key pair per
// pairing and keeps the private half in memory; the source agent seals the
// token to the public half; the API relays the sealed token and never opens it.

// Binding is what a sealed token is bound to: its HPKE info. A token sealed
// for one pairing, pool or pair of clusters does not open under another.
type Binding struct {
	PairingID       string
	SourceFSID      string
	DestinationFSID string
	Pool            string
}

// ErrBinding is returned for a binding with an empty field or a NUL byte.
var ErrBinding = errors.New("mirroring: invalid seal binding")

// ErrSeal is returned when a sealed token does not open.
var ErrSeal = errors.New("mirroring: the sealed token does not open")

const sealDomain = "cefiro-rbd-peer-token-v1"

func (b Binding) info() ([]byte, error) {
	fields := []string{b.PairingID, b.SourceFSID, b.DestinationFSID, b.Pool}
	for _, f := range fields {
		if f == "" || strings.ContainsRune(f, 0) {
			return nil, ErrBinding
		}
	}
	return []byte(sealDomain + "\x00" + strings.Join(fields, "\x00")), nil
}

// RecipientKey is the destination's key of one pairing.
type RecipientKey struct{ priv *ecdh.PrivateKey }

// NewRecipientKey makes a fresh X25519 key pair.
func NewRecipientKey() (*RecipientKey, error) {
	priv, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	return &RecipientKey{priv: priv}, nil
}

// PublicKey is the public half the API relays to the source.
func (k *RecipientKey) PublicKey() []byte { return k.priv.PublicKey().Bytes() }

// Seal seals token to a recipient's public half under a binding.
func Seal(recipientPublic []byte, b Binding, token []byte) ([]byte, error) {
	info, err := b.info()
	if err != nil {
		return nil, err
	}
	pub, err := ecdh.X25519().NewPublicKey(recipientPublic)
	if err != nil {
		return nil, ErrSeal
	}
	pk, err := hpke.NewDHKEMPublicKey(pub)
	if err != nil {
		return nil, ErrSeal
	}
	return hpke.Seal(pk, hpke.HKDFSHA256(), hpke.ChaCha20Poly1305(), info, token)
}

// Open opens a sealed token under the same binding.
func (k *RecipientKey) Open(b Binding, sealed []byte) ([]byte, error) {
	info, err := b.info()
	if err != nil {
		return nil, err
	}
	sk, err := hpke.NewDHKEMPrivateKey(k.priv)
	if err != nil {
		return nil, ErrSeal
	}
	token, err := hpke.Open(sk, hpke.HKDFSHA256(), hpke.ChaCha20Poly1305(), info, sealed)
	if err != nil {
		return nil, ErrSeal
	}
	return token, nil
}

// ErrToken is returned for a bootstrap token that does not decode.
var ErrToken = errors.New("mirroring: the bootstrap token does not decode")

// TokenFSID reads the FSID of a Ceph bootstrap peer token (base64 of a JSON
// object with fsid, client_id, key and mon_host) without returning anything
// else of it.
func TokenFSID(token []byte) (string, error) {
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(token)))
	if err != nil {
		return "", ErrToken
	}
	var t struct {
		FSID string `json:"fsid"`
	}
	if err := json.Unmarshal(raw, &t); err != nil || !ValidFSID(t.FSID) {
		return "", ErrToken
	}
	return t.FSID, nil
}
