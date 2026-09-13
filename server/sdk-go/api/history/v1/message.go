// Package history provides history protobuf types for the Velocity SDK API.
// These are type aliases to the real Temporal protobuf types, ensuring full
// compatibility with protobuf-generated code and protojson serialization.
package history

import (
	historypb "go.temporal.io/api/history/v1"
)

// History represents workflow execution history.
type History = historypb.History

// HistoryEvent represents a single event in workflow history.
type HistoryEvent = historypb.HistoryEvent

// EnableCHASMCallbacks is a placeholder for CHASM callback support.
func EnableCHASMCallbacks() {}
