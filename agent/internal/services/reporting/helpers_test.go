package reporting

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// digestJSON is the wire ResourceVersion of RADOS-derived resources: the hex
// SHA-256 of the document, unchanged since it moved from utils.ComputeDigestJSON
// (TestRadosWireGolden pins it inside every RADOS ChangeSet as well).
func TestDigestJSON(t *testing.T) {
	a := digestJSON([]byte(`{"x":1}`))
	assert.Equal(t, "5041bf1f713df204784353e82f6a4a535931cb64f1f4b4a5aeaffcb720918b22", a)
	assert.Equal(t, a, digestJSON([]byte(`{"x":1}`)), "same payload must produce the same digest")
	assert.NotEqual(t, a, digestJSON([]byte(`{"x":2}`)), "different payloads must produce different digests")
}

// Load reports whether any scan is poisoned: the tests' view of the poison.
func (p *cyclePoison) Load() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.unknown || len(p.scans) > 0
}
