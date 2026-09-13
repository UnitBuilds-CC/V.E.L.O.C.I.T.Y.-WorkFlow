// Package common provides common protobuf types for the Velocity SDK API.
// These are type aliases to the real Temporal protobuf types, ensuring full
// compatibility with protobuf-generated code (.pb.go files) in migrated projects.
package common

import (
	commonpb "go.temporal.io/api/common/v1"
)

// Payload represents a serialized data payload.
// This is a type alias to the real protobuf type for full compatibility.
type Payload = commonpb.Payload

// Payloads is a collection of Payload.
type Payloads = commonpb.Payloads

// RetryPolicy defines the retry policy.
type RetryPolicy = commonpb.RetryPolicy

// WorkflowExecution identifies a workflow execution.
type WorkflowExecution = commonpb.WorkflowExecution

// WorkflowType identifies a workflow type.
type WorkflowType = commonpb.WorkflowType

// ActivityType identifies an activity type.
type ActivityType = commonpb.ActivityType

// SearchAttributes contains search attributes.
type SearchAttributes = commonpb.SearchAttributes

// Memo contains workflow memo.
type Memo = commonpb.Memo

// Header contains workflow header.
type Header = commonpb.Header

// DataBlob represents a raw data blob.
type DataBlob = commonpb.DataBlob

// Priority represents workflow or activity priority.
type Priority = commonpb.Priority

// MeteringMetadata contains metering metadata.
type MeteringMetadata = commonpb.MeteringMetadata

// WorkerVersionStamp contains worker version info.
type WorkerVersionStamp = commonpb.WorkerVersionStamp

// WorkerVersionCapabilities contains worker version capabilities.
type WorkerVersionCapabilities = commonpb.WorkerVersionCapabilities
