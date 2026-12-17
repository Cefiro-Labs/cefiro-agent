package nodemaintenance

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"
)

type nodemaintFacts = nodemaint.CephFacts

func joined(s []string) string { return strings.Join(s, "\n") }

func jsonMarshal(v any) ([]byte, error) { return json.Marshal(v) }

func toString(v any) string { return fmt.Sprint(v) }
