// Package failure provides failure protobuf types for the Velocity SDK API.
// These are type aliases to the real Temporal protobuf types, ensuring full
// compatibility with protobuf-generated code (.pb.go files) in migrated projects.
package failure

import (
	failurepb "go.temporal.io/api/failure/v1"
)

// Failure represents a workflow failure.
type Failure = failurepb.Failure

// FailureInfo contains failure details (type alias to protobuf).
type ApplicationFailureInfo = failurepb.ApplicationFailureInfo

// TimeoutFailureInfo is a timeout failure info.
type TimeoutFailureInfo = failurepb.TimeoutFailureInfo

// CanceledFailureInfo is a canceled failure info.
type CanceledFailureInfo = failurepb.CanceledFailureInfo

// TerminatedFailureInfo is a terminated failure info.
type TerminatedFailureInfo = failurepb.TerminatedFailureInfo

// ServerFailureInfo is a server failure info.
type ServerFailureInfo = failurepb.ServerFailureInfo

// ResetWorkflowFailureInfo is a reset workflow failure info.
type ResetWorkflowFailureInfo = failurepb.ResetWorkflowFailureInfo

// ActivityFailureInfo is an activity failure info.
type ActivityFailureInfo = failurepb.ActivityFailureInfo

// ChildWorkflowExecutionFailureInfo is a child workflow execution failure info.
type ChildWorkflowExecutionFailureInfo = failurepb.ChildWorkflowExecutionFailureInfo
