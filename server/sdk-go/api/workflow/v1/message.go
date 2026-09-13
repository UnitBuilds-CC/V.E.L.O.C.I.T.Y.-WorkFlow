// Package workflow provides workflow protobuf types for the Velocity SDK API.
// These are type aliases to the real Temporal protobuf types, ensuring full
// compatibility with code that uses go.temporal.io/api/workflow/v1 types.
package workflow

import (
	wfpb "go.temporal.io/api/workflow/v1"
)

// WorkflowExecutionInfo contains information about a workflow execution.
type WorkflowExecutionInfo = wfpb.WorkflowExecutionInfo
