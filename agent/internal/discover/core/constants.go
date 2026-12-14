package core

import "github.com/Cefiro-Labs/cefiro-agent/protocol/agentwire"

// Change types of a ResourceChange: the wire values agentwire owns.
const (
	ChangeTypeAdded   = agentwire.ChangeAdded
	ChangeTypeUpdated = agentwire.ChangeUpdated
	ChangeTypeDeleted = agentwire.ChangeDeleted
)
