// Package workflowservice provides workflow service protobuf types for the Velocity SDK API.
// These are type aliases to the real Temporal protobuf types, ensuring full
// compatibility with code that uses go.temporal.io/api/workflowservice/v1 types.
package workflowservice

import (
	servicepb "go.temporal.io/api/workflowservice/v1"
)

// ─── Request/Response Type Aliases ──────────────────────────────────────────────

type DescribeNamespaceRequest = servicepb.DescribeNamespaceRequest
type DescribeNamespaceResponse = servicepb.DescribeNamespaceResponse
type RegisterNamespaceRequest = servicepb.RegisterNamespaceRequest
type RegisterNamespaceResponse = servicepb.RegisterNamespaceResponse
type ListNamespacesRequest = servicepb.ListNamespacesRequest
type ListNamespacesResponse = servicepb.ListNamespacesResponse
type StartWorkflowExecutionRequest = servicepb.StartWorkflowExecutionRequest
type StartWorkflowExecutionResponse = servicepb.StartWorkflowExecutionResponse
type GetSystemInfoRequest = servicepb.GetSystemInfoRequest
type GetSystemInfoResponse = servicepb.GetSystemInfoResponse
type GetSystemInfoResponse_Capabilities = servicepb.GetSystemInfoResponse_Capabilities
type CountWorkflowExecutionsRequest = servicepb.CountWorkflowExecutionsRequest
type CountWorkflowExecutionsResponse = servicepb.CountWorkflowExecutionsResponse
type ListWorkflowExecutionsRequest = servicepb.ListWorkflowExecutionsRequest
type ListWorkflowExecutionsResponse = servicepb.ListWorkflowExecutionsResponse
type GetWorkflowExecutionHistoryRequest = servicepb.GetWorkflowExecutionHistoryRequest
type GetWorkflowExecutionHistoryResponse = servicepb.GetWorkflowExecutionHistoryResponse
type DescribeWorkflowExecutionRequest = servicepb.DescribeWorkflowExecutionRequest
type DescribeWorkflowExecutionResponse = servicepb.DescribeWorkflowExecutionResponse
type StartBatchOperationRequest = servicepb.StartBatchOperationRequest
type StartBatchOperationResponse = servicepb.StartBatchOperationResponse
type DescribeBatchOperationRequest = servicepb.DescribeBatchOperationRequest
type DescribeBatchOperationResponse = servicepb.DescribeBatchOperationResponse
type StartBatchOperationRequest_DeletionOperation = servicepb.StartBatchOperationRequest_DeletionOperation

// ─── WorkflowServiceClient Interface ────────────────────────────────────────────

// WorkflowServiceClient is the gRPC client interface for the workflow service.
type WorkflowServiceClient interface {
	RegisterNamespace(ctx interface{}, in *RegisterNamespaceRequest, opts ...interface{}) (*RegisterNamespaceResponse, error)
	DescribeNamespace(ctx interface{}, in *DescribeNamespaceRequest, opts ...interface{}) (*DescribeNamespaceResponse, error)
	ListNamespaces(ctx interface{}, in *ListNamespacesRequest, opts ...interface{}) (*ListNamespacesResponse, error)
	StartWorkflowExecution(ctx interface{}, in *StartWorkflowExecutionRequest, opts ...interface{}) (*StartWorkflowExecutionResponse, error)
	GetSystemInfo(ctx interface{}, in *GetSystemInfoRequest, opts ...interface{}) (*GetSystemInfoResponse, error)
}


