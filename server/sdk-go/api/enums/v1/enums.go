// Package enums provides enum protobuf types for the Velocity SDK API.
// These are type aliases to the real Temporal protobuf types, ensuring full
// compatibility with protobuf-generated code (.pb.go files) in migrated projects.
package enums

import (
	enumspb "go.temporal.io/api/enums/v1"
)

// WorkflowExecutionStatus is the status of a workflow execution.
type WorkflowExecutionStatus = enumspb.WorkflowExecutionStatus

const (
	WORKFLOW_EXECUTION_STATUS_UNSPECIFIED          = enumspb.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED
	WORKFLOW_EXECUTION_STATUS_RUNNING              = enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	WORKFLOW_EXECUTION_STATUS_COMPLETED            = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	WORKFLOW_EXECUTION_STATUS_FAILED               = enumspb.WORKFLOW_EXECUTION_STATUS_FAILED
	WORKFLOW_EXECUTION_STATUS_CANCELED             = enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED
	WORKFLOW_EXECUTION_STATUS_TERMINATED           = enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED
	WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW     = enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW
	WORKFLOW_EXECUTION_STATUS_TIMED_OUT            = enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT
)

// ScheduleOverlapPolicy controls what happens when a schedule fires while another is running.
type ScheduleOverlapPolicy = enumspb.ScheduleOverlapPolicy

const (
	SCHEDULE_OVERLAP_POLICY_UNSPECIFIED      = enumspb.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED
	SCHEDULE_OVERLAP_POLICY_SKIP             = enumspb.SCHEDULE_OVERLAP_POLICY_SKIP
	SCHEDULE_OVERLAP_POLICY_BUFFER_ONE       = enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE
	SCHEDULE_OVERLAP_POLICY_BUFFER_ALL       = enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL
	SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER     = enumspb.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER
	SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER  = enumspb.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER
	SCHEDULE_OVERLAP_POLICY_ALLOW_ALL        = enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL
)

// EventType is the type of a history event.
type EventType = enumspb.EventType

// HistoryEventFilterType is the filter type for history events.
type HistoryEventFilterType = enumspb.HistoryEventFilterType

const (
	HISTORY_EVENT_FILTER_TYPE_UNSPECIFIED  = enumspb.HISTORY_EVENT_FILTER_TYPE_UNSPECIFIED
	HISTORY_EVENT_FILTER_TYPE_ALL_EVENT    = enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT
	HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT  = enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT
)

// IndexedValueType is the type of an indexed value.
type IndexedValueType = enumspb.IndexedValueType

const (
	INDEXED_VALUE_TYPE_UNSPECIFIED  = enumspb.INDEXED_VALUE_TYPE_UNSPECIFIED
	INDEXED_VALUE_TYPE_TEXT         = enumspb.INDEXED_VALUE_TYPE_TEXT
	INDEXED_VALUE_TYPE_KEYWORD      = enumspb.INDEXED_VALUE_TYPE_KEYWORD
	INDEXED_VALUE_TYPE_INT          = enumspb.INDEXED_VALUE_TYPE_INT
	INDEXED_VALUE_TYPE_DOUBLE       = enumspb.INDEXED_VALUE_TYPE_DOUBLE
	INDEXED_VALUE_TYPE_BOOL         = enumspb.INDEXED_VALUE_TYPE_BOOL
	INDEXED_VALUE_TYPE_DATETIME     = enumspb.INDEXED_VALUE_TYPE_DATETIME
	INDEXED_VALUE_TYPE_KEYWORD_LIST = enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST
)

// TimeoutType is the type of timeout.
type TimeoutType = enumspb.TimeoutType

// RetryState is the retry state.
type RetryState = enumspb.RetryState

// WorkflowIdReusePolicy controls whether a workflow ID can be reused.
type WorkflowIdReusePolicy = enumspb.WorkflowIdReusePolicy

const (
	WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED                = enumspb.WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED
	WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE            = enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE
	WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY = enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY
	WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE           = enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE
	WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING       = enumspb.WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING
)

// WorkflowIdConflictPolicy controls behavior when a workflow ID conflict occurs.
type WorkflowIdConflictPolicy = enumspb.WorkflowIdConflictPolicy

const (
	WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED          = enumspb.WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED
	WORKFLOW_ID_CONFLICT_POLICY_FAIL                 = enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL
	WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING         = enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING
	WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING   = enumspb.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING
)

// TaskQueueType is the type of task queue.
type TaskQueueType = enumspb.TaskQueueType

// Severity is the severity level.
type Severity = enumspb.Severity

// ResetReapplyType controls what to reapply on reset.
type ResetReapplyType = enumspb.ResetReapplyType

// ParentClosePolicy is the policy for child workflows when parent closes.
type ParentClosePolicy = enumspb.ParentClosePolicy

// BatchOperationState is the state of a batch operation.
type BatchOperationState = enumspb.BatchOperationState

const (
	BATCH_OPERATION_STATE_UNSPECIFIED = enumspb.BATCH_OPERATION_STATE_UNSPECIFIED
	BATCH_OPERATION_STATE_RUNNING     = enumspb.BATCH_OPERATION_STATE_RUNNING
	BATCH_OPERATION_STATE_COMPLETED   = enumspb.BATCH_OPERATION_STATE_COMPLETED
	BATCH_OPERATION_STATE_FAILED      = enumspb.BATCH_OPERATION_STATE_FAILED
)
