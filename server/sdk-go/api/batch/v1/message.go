// Package batch provides batch operation protobuf types for the Velocity SDK API.
// These are type aliases to the real Temporal protobuf types, ensuring full
// compatibility with code that uses go.temporal.io/api/batch/v1 types.
package batch

import (
	batchpb "go.temporal.io/api/batch/v1"
)

// BatchOperationDeletion is a batch deletion operation.
type BatchOperationDeletion = batchpb.BatchOperationDeletion
