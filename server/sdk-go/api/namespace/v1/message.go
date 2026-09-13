// Package namespace provides namespace protobuf types for the Velocity SDK API.
// These are type aliases to the real Temporal protobuf types, ensuring full
// compatibility with code that uses go.temporal.io/api/namespace/v1 types.
package namespace

import (
	nspbp "go.temporal.io/api/namespace/v1"
)

// NamespaceInfo contains namespace metadata.
type NamespaceInfo = nspbp.NamespaceInfo
