package mountmaintenance

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCompatibleCSIImageReadsTheWholeTag(t *testing.T) {
	for image, want := range map[string]bool{
		"quay.io/cephcsi/cephcsi:v3.17.1":                      true,
		"quay.io/cephcsi/cephcsi:v3.17.1+build.5":              true,
		"quay.io/cephcsi/cephcsi:v3.17.2":                      true,
		"quay.io/cephcsi/cephcsi:v3.18.0-rc.1":                 true,
		"quay.io/cephcsi/cephcsi:v4.0.0":                       true,
		"quay.io/cephcsi/cephcsi:v3.17.1-rc.1":                 false,
		"quay.io/cephcsi/cephcsi:v3.17.1basura":                false,
		"quay.io/cephcsi/cephcsi:v3.17.0":                      false,
		"quay.io/cephcsi/cephcsi:v3.17":                        false,
		"quay.io/cephcsi/cephcsi:latest":                       false,
		"quay.io/cephcsi/cephcsi@sha256:abc":                   false,
		"mirror.local:5000/storage/cephcsi:v3.17.1@sha256:abc": true,
	} {
		require.Equal(t, want, compatibleCSIImage(image), image)
	}
}
