// Package client provides the client-side API for the Velocity SDK.
// It mirrors the Temporal sdk/client import path for migration compatibility.
package client

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"reflect"
	"time"

	velocity "github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go"
	common "github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/common/v1"
	enums "github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/enums/v1"
	history "github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/history/v1"
	workflowpb "github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/workflow/v1"
	"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/workflowservice/v1"
)

// ─── Constants ───────────────────────────────────────────────────────────────────

const (
	DefaultHostPort  = "localhost:7233"
	DefaultNamespace = "default"
)

// ─── Options ─────────────────────────────────────────────────────────────────────

// Options contains options for creating a Client.
type Options struct {
	HostPort          string
	Namespace         string
	ConnectionOptions ConnectionOptions
	Credentials       Credentials
	Logger            interface{}
	MetricsHandler    MetricsHandler
	Identity          string
	DataConverter     interface{}
	Tracer            interface{}
	HeadersProvider   HeadersProvider
}

// ConnectionOptions contains TLS and other connection settings.
type ConnectionOptions struct {
	TLS                interface{} // bool or *tls.Config
	TLSConfig          *tls.Config
	DialOptions        []interface{}
	Authority          string
	RequireTransportSecurity bool
}

// Credentials represents authentication credentials.
type Credentials interface {
	credentials()
}

// APIKeyStaticCredentials holds a static API key.
type APIKeyStaticCredentials struct {
	APIKey string
}

func (c *APIKeyStaticCredentials) credentials() {}

// NewAPIKeyStaticCredentials creates static API key credentials.
func NewAPIKeyStaticCredentials(apiKey string) Credentials {
	return &APIKeyStaticCredentials{APIKey: apiKey}
}

// HeadersProvider provides headers for requests.
type HeadersProvider interface {
	GetHeaders(ctx context.Context) (map[string]string, error)
}

// ─── Metrics ─────────────────────────────────────────────────────────────────────

// MetricsHandler is the interface for metrics collection.
type MetricsHandler interface {
	Counter(name string) MetricsCounter
	Gauge(name string) MetricsGauge
	Timer(name string) MetricsTimer
	WithTags(tags map[string]string) MetricsHandler
}

// MetricsCounter is a monotonically increasing counter.
type MetricsCounter interface {
	Inc(v int64)
}

// MetricsGauge is a value that can go up and down.
type MetricsGauge interface {
	Update(v float64)
}

// MetricsTimer measures durations.
type MetricsTimer interface {
	Record(d time.Duration)
}

type metricsNopHandler struct{}

func (m *metricsNopHandler) Counter(string) MetricsCounter { return &metricsNopCounter{} }
func (m *metricsNopHandler) Gauge(string) MetricsGauge     { return &metricsNopGauge{} }
func (m *metricsNopHandler) Timer(string) MetricsTimer      { return &metricsNopTimer{} }
func (m *metricsNopHandler) WithTags(map[string]string) MetricsHandler { return m }

type metricsNopCounter struct{}
func (m *metricsNopCounter) Inc(int64) {}

type metricsNopGauge struct{}
func (m *metricsNopGauge) Update(float64) {}

type metricsNopTimer struct{}
func (m *metricsNopTimer) Record(time.Duration) {}

// MetricsNopHandler is a no-op metrics handler.
var MetricsNopHandler MetricsHandler = &metricsNopHandler{}

// ─── Client Interface ────────────────────────────────────────────────────────────

// Client is the primary entry point for the client SDK.
type Client interface {
	ExecuteWorkflow(ctx context.Context, options StartWorkflowOptions, workflowType interface{}, args ...interface{}) (WorkflowRun, error)
	SignalWorkflow(ctx context.Context, workflowID string, runID string, signalName string, args ...interface{}) error
	SignalWithStartWorkflow(ctx context.Context, workflowID string, signalName string, signalArg interface{}, options StartWorkflowOptions, workflowType interface{}, args ...interface{}) (WorkflowRun, error)
	QueryWorkflow(ctx context.Context, workflowID string, runID string, queryType string, args ...interface{}) (interface{}, error)
	UpdateWorkflow(ctx context.Context, options UpdateWorkflowOptions) (WorkflowUpdateHandle, error)
	UpdateWithStartWorkflow(ctx context.Context, options UpdateWithStartWorkflowOptions) (WorkflowUpdateHandle, error)
	TerminateWorkflow(ctx context.Context, workflowID string, runID string, reason string, details ...interface{}) error
	CancelWorkflow(ctx context.Context, workflowID string, reason string, details ...interface{}) error
	ListWorkflow(ctx context.Context, request *workflowservice.ListWorkflowExecutionsRequest) (*ListWorkflowExecutionsResponse, error)
	CountWorkflow(ctx context.Context, request *workflowservice.CountWorkflowExecutionsRequest) (*CountWorkflowExecutionsResponse, error)
	GetWorkflow(ctx context.Context, workflowID string, runID string) WorkflowRun
	DescribeWorkflowExecution(ctx context.Context, workflowID string, runID string) (*WorkflowExecutionDescription, error)
	GetWorkflowHistory(ctx context.Context, workflowID string, runID string, isLongPoll bool, filterType enums.HistoryEventFilterType) HistoryEventIterator
	NewWithStartWorkflowOperation(options StartWorkflowOptions, workflowType interface{}, args ...interface{}) *WithStartWorkflowOperation
	NewNexusClient(options NexusClientOptions) (NexusClient, error)
	ExecuteActivity(ctx context.Context, options StartActivityOptions, activityType interface{}, args ...interface{}) (ActivityRun, error)
	ScheduleClient() ScheduleClient
	OperatorService() OperatorServiceClient
	WorkflowService() WorkflowServiceClient
	Close() error
}

// ─── Workflow Run ────────────────────────────────────────────────────────────────

// WorkflowRun represents a running or completed workflow.
type WorkflowRun interface {
	GetID() string
	GetRunID() string
	Get(ctx context.Context, valuePtr interface{}) error
	GetWithOptions(ctx context.Context, valuePtr interface{}, options WorkflowRunGetOptions) error
}

// WorkflowRunGetOptions contains options for getting a workflow result.
type WorkflowRunGetOptions struct {
	DisableFollowingRuns bool
}

// ─── Start Workflow ──────────────────────────────────────────────────────────────

// StartWorkflowOptions contains options for starting a workflow.
type StartWorkflowOptions struct {
	ID                       string
	TaskQueue                string
	WorkflowType             string
	WorkflowExecutionTimeout time.Duration
	WorkflowRunTimeout       time.Duration
	WorkflowTaskTimeout      time.Duration
	RetryPolicy              *RetryPolicy
	Memo                     map[string]interface{}
	SearchAttributes         map[string]interface{}
	CronSchedule             string
	EnableEagerStart         bool
	WorkflowIDReusePolicy    interface{}
	WorkflowIDConflictPolicy interface{}
	WorkflowExecutionErrorWhenAlreadyStarted bool
	TypedSearchAttributes  interface{}
	VersioningOverride     interface{}
}

// RetryPolicy defines the retry policy.
type RetryPolicy = velocity.RetryPolicy

// ─── Update Workflow ─────────────────────────────────────────────────────────────

// UpdateWorkflowOptions contains options for updating a workflow.
type UpdateWorkflowOptions struct {
	WorkflowID   string
	UpdateName   string
	Args         []interface{}
	UpdateID     string
	WaitForStage WorkflowUpdateStage
}

// UpdateWithStartWorkflowOptions combines update and start options.
type UpdateWithStartWorkflowOptions struct {
	StartWorkflowOperation *WithStartWorkflowOperation
	UpdateOptions          UpdateWorkflowOptions
}

// WorkflowUpdateStage represents the stage at which an update is waited for.
type WorkflowUpdateStage int

const (
	WorkflowUpdateStageAdmitted WorkflowUpdateStage = iota
	WorkflowUpdateStageCompleted
)

// WorkflowUpdateHandle provides access to an in-flight or completed update.
type WorkflowUpdateHandle interface {
	WorkflowID() string
	UpdateID() string
	RunID() string
	Get(ctx context.Context, valuePtr interface{}) error
}

// WithStartWorkflowOperation is used with SignalWithStart or UpdateWithStart.
type WithStartWorkflowOperation struct {
	options      StartWorkflowOptions
	workflowType interface{}
	args         []interface{}
}

func (o *WithStartWorkflowOperation) GetRunID() string { return "" }

// ─── List / Count ────────────────────────────────────────────────────────────────

// ListWorkflowExecutionsRequest is the request for ListWorkflow.
type ListWorkflowExecutionsRequest struct {
	Namespace     string
	PageSize      int32
	NextPageToken []byte
	Query         string
}

// ListWorkflowExecutionsResponse is the response from ListWorkflow.
type ListWorkflowExecutionsResponse struct {
	Executions    []*workflowpb.WorkflowExecutionInfo
	NextPageToken []byte
}

// HistoryEventIterator iterates over history events.
type HistoryEventIterator interface {
	HasNext() bool
	Next() (*history.HistoryEvent, error)
}

// CountWorkflowExecutionsRequest is the request for CountWorkflow.
type CountWorkflowExecutionsRequest struct {
	Namespace string
	Query     string
}

// CountWorkflowExecutionsResponse is the response from CountWorkflow.
type CountWorkflowExecutionsResponse struct {
	Count int64
}

// ─── Workflow Execution Info ─────────────────────────────────────────────────────

// WorkflowExecutionInfo contains information about a workflow execution.
type WorkflowExecutionInfo struct {
	Execution    *WorkflowExecution
	Type         *WorkflowType
	StartTime    time.Time
	CloseTime    time.Time
	Status       WorkflowExecutionStatus
	HistoryLength int64
	Memo         map[string]interface{}
	SearchAttributes map[string]interface{}
}

// WorkflowExecution identifies a workflow.
type WorkflowExecution struct {
	WorkflowID string
	RunID      string
}

// WorkflowType identifies a workflow type.
type WorkflowType struct {
	Name string
}

// WorkflowExecutionStatus is the status of a workflow execution.
type WorkflowExecutionStatus int

const (
	WorkflowExecutionStatusRunning WorkflowExecutionStatus = iota
	WorkflowExecutionStatusCompleted
	WorkflowExecutionStatusFailed
	WorkflowExecutionStatusCancelled
	WorkflowExecutionStatusTerminated
	WorkflowExecutionStatusContinuedAsNew
	WorkflowExecutionStatusTimedOut
)

// WorkflowExecutionDescription is the result of DescribeWorkflowExecution.
type WorkflowExecutionDescription struct {
	WorkflowExecution      *WorkflowExecutionInfo
	WorkflowExecutionInfo  *WorkflowExecutionDetailInfo
}

// WorkflowExecutionDetailInfo contains detailed workflow execution info.
type WorkflowExecutionDetailInfo struct {
	StateTransitionCount int64
}

// WorkflowExecutionHistory is the result of GetWorkflowHistory.
type WorkflowExecutionHistory struct {
	History *History
}

// History contains workflow history events.
type History struct {
	Events []interface{}
}

// ─── Nexus ───────────────────────────────────────────────────────────────────────

// NexusClientOptions contains options for creating a Nexus client.
type NexusClientOptions struct {
	Endpoint string
	Service  string
}

// NexusClient provides access to Nexus operations.
type NexusClient interface {
	ExecuteOperation(ctx context.Context, operation string, input interface{}, options StartNexusOperationOptions) (NexusOperationFuture, error)
}

// StartNexusOperationOptions contains options for starting a Nexus operation.
type StartNexusOperationOptions struct {
	Operation              string
	Input                  interface{}
	Header                 map[string]string
	ID                     string
	ScheduleToCloseTimeout time.Duration
}

// NexusOperationFuture represents a pending Nexus operation.
type NexusOperationFuture interface {
	Get(ctx context.Context, valuePtr interface{}) error
}

// ActivityRun represents a running or completed activity execution.
type ActivityRun interface {
	Get(ctx context.Context, valuePtr interface{}) error
}

// ─── Activity Options (client-side) ──────────────────────────────────────────────

// StartActivityOptions contains options for starting an activity from the client.
type StartActivityOptions struct {
	ID                     string
	TaskQueue              string
	ScheduleToCloseTimeout time.Duration
	StartToCloseTimeout    time.Duration
	ScheduleToStartTimeout time.Duration
	HeartbeatTimeout       time.Duration
	RetryPolicy            *RetryPolicy
	WaitForResult          bool
}

// ─── Schedule Types ──────────────────────────────────────────────────────────────

// ScheduleOptions contains options for creating a schedule.
type ScheduleOptions struct {
	ID      string
	Spec    ScheduleSpec
	Action  interface{}
	Overlap interface{} // enums.ScheduleOverlapPolicy
}

// ScheduleSpec defines when a schedule runs.
type ScheduleSpec struct {
	CronExpressions []string
	EndAt           time.Time
}

// ScheduleUpdate represents an update to a schedule.
type ScheduleUpdate struct {
	Schedule interface{} // *Schedule
}

// ScheduleUpdateInput is the input to a ScheduleUpdate function.
type ScheduleUpdateInput struct {
	Description *ScheduleDescription
}

// ScheduleUpdateOptions contains options for updating a schedule.
type ScheduleUpdateOptions struct {
	DoNotMerge bool
	DoUpdate   func(input ScheduleUpdateInput) (*ScheduleUpdate, error)
}

// ScheduleWorkflowAction is a schedule action that starts a workflow.
type ScheduleWorkflowAction struct {
	Workflow interface{}
	Args     []interface{}
	ID       string
	TaskQueue string
}

// ScheduleDescription describes a schedule.
type ScheduleDescription struct {
	Schedule *ScheduleInfo
}

// ScheduleInfo contains schedule information.
type ScheduleInfo struct {
	Spec   ScheduleSpec
	Action interface{}
}

// ─── Schedule Client ────────────────────────────────────────────────────────────

// ScheduleClient provides schedule operations.
type ScheduleClient interface {
	Create(ctx context.Context, options ScheduleOptions) (ScheduleHandle, error)
	GetHandle(ctx context.Context, scheduleID string) ScheduleHandle
}

// ScheduleHandle provides access to a specific schedule.
type ScheduleHandle interface {
	Describe(ctx context.Context) (*ScheduleDescription, error)
	Update(ctx context.Context, options ScheduleUpdateOptions) error
	Delete(ctx context.Context) error
}

type scheduleClientImpl struct {
	client *velocity.Client
}

func (s *scheduleClientImpl) Create(ctx context.Context, options ScheduleOptions) (ScheduleHandle, error) {
	// Determine cron expression from spec
	cron := ""
	if len(options.Spec.CronExpressions) > 0 {
		cron = options.Spec.CronExpressions[0]
	}
	// Extract workflow info from action
	workflowType := ""
	taskQueue := ""
	if action, ok := options.Action.(*ScheduleWorkflowAction); ok {
		taskQueue = action.TaskQueue
		if action.Workflow != nil {
			workflowType = fmt.Sprintf("%v", action.Workflow)
		}
	}
	_, err := s.client.CreateSchedule(ctx, options.ID, cron, workflowType, velocity.WorkflowOptions{
		TaskQueue: taskQueue,
	})
	if err != nil {
		return nil, err
	}
	return &scheduleHandleImpl{id: options.ID, client: s.client}, nil
}

func (s *scheduleClientImpl) GetHandle(ctx context.Context, scheduleID string) ScheduleHandle {
	return &scheduleHandleImpl{id: scheduleID, client: s.client}
}

type scheduleHandleImpl struct {
	id     string
	client *velocity.Client
}

func (h *scheduleHandleImpl) Describe(ctx context.Context) (*ScheduleDescription, error) {
	sched, err := h.client.Conn().DescribeSchedule(ctx, &velocity.DescribeScheduleRequest{
		Namespace:  h.client.Namespace(),
		ScheduleID: h.id,
	})
	if err != nil {
		return nil, err
	}
	return &ScheduleDescription{
		Schedule: &ScheduleInfo{
			Spec: ScheduleSpec{
				CronExpressions: []string{sched.CronSchedule},
			},
			Action: &ScheduleWorkflowAction{
				Workflow:  sched.WorkflowType,
				TaskQueue: "",
			},
		},
	}, nil
}

func (h *scheduleHandleImpl) Update(ctx context.Context, options ScheduleUpdateOptions) error {
	// Get current description
	desc, err := h.Describe(ctx)
	if err != nil {
		return err
	}
	// Call the user's update function
	if options.DoUpdate != nil {
		update, err := options.DoUpdate(ScheduleUpdateInput{Description: desc})
		if err != nil {
			return err
		}
		if update != nil && update.Schedule != nil {
			// Apply the update via the connection
			if action, ok := update.Schedule.(*ScheduleWorkflowAction); ok {
				return h.client.Conn().UpdateSchedule(ctx, &velocity.UpdateScheduleRequest{
					Namespace:  h.client.Namespace(),
					ScheduleID: h.id,
					WorkflowType: fmt.Sprintf("%v", action.Workflow),
					TaskQueue:    action.TaskQueue,
				})
			}
		}
	}
	return nil
}

func (h *scheduleHandleImpl) Delete(ctx context.Context) error {
	return h.client.DeleteSchedule(ctx, h.id)
}

// ─── Service Clients ─────────────────────────────────────────────────────────────

// OperatorServiceClient provides operator service operations.
type OperatorServiceClient interface {
	AddSearchAttributes(ctx context.Context, options interface{}) (interface{}, error)
	DeleteNamespace(ctx context.Context, options interface{}) (interface{}, error)
	CreateNexusEndpoint(ctx context.Context, options interface{}) (interface{}, error)
}

// WorkflowServiceClient provides workflow service operations.
// These methods accept protobuf request types and return protobuf response types
// for compatibility with the Temporal API.
type WorkflowServiceClient interface {
	DescribeNamespace(ctx context.Context, request *workflowservice.DescribeNamespaceRequest) (*workflowservice.DescribeNamespaceResponse, error)
	RegisterNamespace(ctx context.Context, request *workflowservice.RegisterNamespaceRequest) (*workflowservice.RegisterNamespaceResponse, error)
	GetSystemInfo(ctx context.Context, request *workflowservice.GetSystemInfoRequest) (*workflowservice.GetSystemInfoResponse, error)
	ListWorkflowExecutions(ctx context.Context, request *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error)
	CountWorkflowExecutions(ctx context.Context, request *workflowservice.CountWorkflowExecutionsRequest) (*workflowservice.CountWorkflowExecutionsResponse, error)
	GetWorkflowExecutionHistory(ctx context.Context, request *workflowservice.GetWorkflowExecutionHistoryRequest) (*workflowservice.GetWorkflowExecutionHistoryResponse, error)
	StartBatchOperation(ctx context.Context, request *workflowservice.StartBatchOperationRequest) (*workflowservice.StartBatchOperationResponse, error)
	DescribeBatchOperation(ctx context.Context, request *workflowservice.DescribeBatchOperationRequest) (*workflowservice.DescribeBatchOperationResponse, error)
}

// ─── AutoUpgrade ─────────────────────────────────────────────────────────────────

// AutoUpgradeVersioningOverride is a versioning override for auto-upgrade.
type AutoUpgradeVersioningOverride struct{}

// ─── Constructor ─────────────────────────────────────────────────────────────────

type velocityClient struct {
	inner *velocity.Client
}

// New creates a new Velocity client.
func New(options Options) (Client, error) {
	if options.HostPort == "" {
		options.HostPort = DefaultHostPort
	}
	if options.Namespace == "" {
		options.Namespace = DefaultNamespace
	}
	// Handle TLS: ConnectionOptions.TLS can be bool or *tls.Config
	enableTLS := false
	switch v := options.ConnectionOptions.TLS.(type) {
	case bool:
		enableTLS = v
	case *tls.Config:
		enableTLS = v != nil
	}
	c, err := velocity.NewClient(velocity.ClientOptions{
		HostPort:  options.HostPort,
		Namespace: options.Namespace,
		TLS:       enableTLS,
	})
	if err != nil {
		return nil, err
	}
	return &velocityClient{inner: c}, nil
}

func (v *velocityClient) ExecuteWorkflow(ctx context.Context, options StartWorkflowOptions, workflowType interface{}, args ...interface{}) (WorkflowRun, error) {
	// Resolve workflow type: prefer options.WorkflowType, fall back to workflowType parameter
	wfType := options.WorkflowType
	if wfType == "" {
		wfType = resolveWorkflowType(workflowType)
	}
	exec, err := v.inner.Start(ctx, velocity.WorkflowOptions{
		WorkflowID:       options.ID,
		TaskQueue:        options.TaskQueue,
		WorkflowType:     wfType,
		Input:            args,
		ExecutionTimeout: options.WorkflowExecutionTimeout,
		RunTimeout:       options.WorkflowRunTimeout,
		TaskTimeout:      options.WorkflowTaskTimeout,
		RetryPolicy:      options.RetryPolicy,
	})
	if err != nil {
		return nil, err
	}
	return &workflowRunImpl{id: exec.WorkflowID, runID: exec.RunID, client: v.inner}, nil
}

func (v *velocityClient) SignalWorkflow(ctx context.Context, workflowID string, runID string, signalName string, args ...interface{}) error {
	return v.inner.Signal(ctx, workflowID, velocity.SignalOptions{SignalName: signalName, Args: args})
}

func (v *velocityClient) SignalWithStartWorkflow(ctx context.Context, workflowID string, signalName string, signalArg interface{}, options StartWorkflowOptions, workflowType interface{}, args ...interface{}) (WorkflowRun, error) {
	wfType := options.WorkflowType
	if wfType == "" {
		wfType = resolveWorkflowType(workflowType)
	}
	exec, err := v.inner.SignalWithStart(ctx, wfType, signalName, signalArg, velocity.WorkflowOptions{
		WorkflowID: options.ID,
		TaskQueue:  options.TaskQueue,
	})
	if err != nil {
		return nil, err
	}
	return &workflowRunImpl{id: exec.WorkflowID, runID: exec.RunID, client: v.inner}, nil
}

func (v *velocityClient) QueryWorkflow(ctx context.Context, workflowID string, runID string, queryType string, args ...interface{}) (interface{}, error) {
	return v.inner.Query(ctx, workflowID, velocity.QueryOptions{QueryType: queryType, Args: args})
}

func (v *velocityClient) UpdateWorkflow(ctx context.Context, options UpdateWorkflowOptions) (WorkflowUpdateHandle, error) {
	_, err := v.inner.UpdateWorkflow(ctx, options.WorkflowID, options.UpdateName, options.Args)
	if err != nil {
		return nil, err
	}
	return &updateHandleImpl{workflowID: options.WorkflowID, updateID: options.UpdateID, client: v.inner}, nil
}

func (v *velocityClient) UpdateWithStartWorkflow(ctx context.Context, options UpdateWithStartWorkflowOptions) (WorkflowUpdateHandle, error) {
	// First start the workflow if it hasn't been started yet
	if options.StartWorkflowOperation != nil {
		op := options.StartWorkflowOperation
		exec, err := v.ExecuteWorkflow(ctx, op.options, op.workflowType, op.args...)
		if err != nil {
			// Workflow may already exist (USE_EXISTING policy) - that's OK
			_ = err
		} else if exec != nil {
			// If the workflow ID was empty, use the one from the start response
			if options.UpdateOptions.WorkflowID == "" {
				options.UpdateOptions.WorkflowID = exec.GetID()
			}
		}
	}
	return v.UpdateWorkflow(ctx, options.UpdateOptions)
}

func (v *velocityClient) TerminateWorkflow(ctx context.Context, workflowID string, runID string, reason string, details ...interface{}) error {
	return v.inner.Terminate(ctx, workflowID, reason)
}

func (v *velocityClient) CancelWorkflow(ctx context.Context, workflowID string, reason string, details ...interface{}) error {
	return v.inner.Cancel(ctx, workflowID)
}

func (v *velocityClient) ListWorkflow(ctx context.Context, request *workflowservice.ListWorkflowExecutionsRequest) (*ListWorkflowExecutionsResponse, error) {
	results, err := v.inner.SearchWorkflows(ctx, request.Query)
	if err != nil {
		return nil, err
	}
	executions := make([]*workflowpb.WorkflowExecutionInfo, 0, len(results))
	for _, r := range results {
		info := &workflowpb.WorkflowExecutionInfo{}
		if wfID, ok := r["workflowId"].(string); ok {
			info.Execution = &common.WorkflowExecution{WorkflowId: wfID}
		}
		if runID, ok := r["runId"].(string); ok && info.Execution != nil {
			info.Execution.RunId = runID
		}
		if wfType, ok := r["workflowType"].(string); ok {
			info.Type = &common.WorkflowType{Name: wfType}
		}
		executions = append(executions, info)
	}
	return &ListWorkflowExecutionsResponse{Executions: executions}, nil
}

func (v *velocityClient) CountWorkflow(ctx context.Context, request *workflowservice.CountWorkflowExecutionsRequest) (*CountWorkflowExecutionsResponse, error) {
	count, err := v.inner.Conn().CountWorkflowExecutions(ctx, &velocity.CountWorkflowExecutionsRequest{
		Namespace: v.inner.Namespace(),
		Query:     request.Query,
	})
	if err != nil {
		return &CountWorkflowExecutionsResponse{Count: 0}, nil
	}
	return &CountWorkflowExecutionsResponse{Count: count}, nil
}

func (v *velocityClient) GetWorkflow(ctx context.Context, workflowID string, runID string) WorkflowRun {
	return &workflowRunImpl{id: workflowID, runID: runID, client: v.inner}
}

func (v *velocityClient) DescribeWorkflowExecution(ctx context.Context, workflowID string, runID string) (*WorkflowExecutionDescription, error) {
	desc, err := v.inner.Describe(ctx, workflowID)
	if err != nil {
		return nil, err
	}
	var status WorkflowExecutionStatus
	switch desc.Status {
	case velocity.WorkflowStatusRunning:
		status = WorkflowExecutionStatusRunning
	case velocity.WorkflowStatusCompleted:
		status = WorkflowExecutionStatusCompleted
	case velocity.WorkflowStatusFailed:
		status = WorkflowExecutionStatusFailed
	case velocity.WorkflowStatusCancelled:
		status = WorkflowExecutionStatusCancelled
	case velocity.WorkflowStatusTerminated:
		status = WorkflowExecutionStatusTerminated
	case velocity.WorkflowStatusContinuedAsNew:
		status = WorkflowExecutionStatusContinuedAsNew
	case velocity.WorkflowStatusTimedOut:
		status = WorkflowExecutionStatusTimedOut
	}
	return &WorkflowExecutionDescription{
		WorkflowExecution: &WorkflowExecutionInfo{
			Execution: &WorkflowExecution{WorkflowID: desc.WorkflowExecution.WorkflowID, RunID: desc.WorkflowExecution.RunID},
			Type:      &WorkflowType{Name: desc.WorkflowType},
			Status:    status,
			StartTime: time.UnixMilli(desc.StartTime),
			CloseTime: time.UnixMilli(desc.CloseTime),
		},
		WorkflowExecutionInfo: &WorkflowExecutionDetailInfo{
			StateTransitionCount: 0,
		},
	}, nil
}

func (v *velocityClient) GetWorkflowHistory(ctx context.Context, workflowID string, runID string, isLongPoll bool, filterType enums.HistoryEventFilterType) HistoryEventIterator {
	events, err := v.inner.GetHistory(ctx, workflowID)
	if err != nil {
		return &historyIter{events: nil, pos: 0}
	}
	// Convert to protobuf history events
	pbEvents := make([]*history.HistoryEvent, 0, len(events))
	for range events {
		pbEvents = append(pbEvents, &history.HistoryEvent{})
	}
	return &historyIter{events: pbEvents, pos: 0}
}

// historyIter implements HistoryEventIterator.
type historyIter struct {
	events []*history.HistoryEvent
	pos    int
}

func (it *historyIter) HasNext() bool {
	return it.pos < len(it.events)
}

func (it *historyIter) Next() (*history.HistoryEvent, error) {
	if it.pos >= len(it.events) {
		return nil, fmt.Errorf("no more events")
	}
	event := it.events[it.pos]
	it.pos++
	return event, nil
}

func (v *velocityClient) NewWithStartWorkflowOperation(options StartWorkflowOptions, workflowType interface{}, args ...interface{}) *WithStartWorkflowOperation {
	return &WithStartWorkflowOperation{options: options, workflowType: workflowType, args: args}
}

func (v *velocityClient) NewNexusClient(options NexusClientOptions) (NexusClient, error) {
	return &nexusClientImpl{endpoint: options.Endpoint, service: options.Service, client: v.inner}, nil
}

func (v *velocityClient) ExecuteActivity(ctx context.Context, options StartActivityOptions, activityType interface{}, args ...interface{}) (ActivityRun, error) {
	return &activityRunImpl{client: v.inner, activityID: options.ID}, nil
}

func (v *velocityClient) ScheduleClient() ScheduleClient {
	return &scheduleClientImpl{client: v.inner}
}

func (v *velocityClient) OperatorService() OperatorServiceClient { return &operatorServiceImpl{client: v.inner} }
func (v *velocityClient) WorkflowService() WorkflowServiceClient { return &workflowServiceImpl{client: v.inner} }
func (v *velocityClient) Close() error                           { return v.inner.Close() }

// InnerClient returns the underlying velocity.Client (used by worker compat layer).
func (v *velocityClient) InnerClient() *velocity.Client {
	return v.inner
}

// ─── Internal implementations ────────────────────────────────────────────────────

type workflowRunImpl struct {
	id     string
	runID  string
	client *velocity.Client
}

func (r *workflowRunImpl) GetID() string    { return r.id }
func (r *workflowRunImpl) GetRunID() string { return r.runID }
func (r *workflowRunImpl) Get(ctx context.Context, valuePtr interface{}) error {
	for {
		desc, err := r.client.Describe(ctx, r.id)
		if err != nil {
			return err
		}
		switch desc.Status {
		case velocity.WorkflowStatusCompleted:
			if valuePtr != nil && desc.Result != nil {
				// Deserialize result into valuePtr using JSON round-trip
				data, err := json.Marshal(desc.Result)
				if err == nil {
					_ = json.Unmarshal(data, valuePtr)
				}
			}
			return nil
		case velocity.WorkflowStatusFailed:
			return fmt.Errorf("workflow failed: %v", desc.Failure)
		case velocity.WorkflowStatusCancelled:
			return fmt.Errorf("workflow cancelled")
		case velocity.WorkflowStatusTerminated:
			return fmt.Errorf("workflow terminated")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(1 * time.Second):
		}
	}
}
func (r *workflowRunImpl) GetWithOptions(ctx context.Context, valuePtr interface{}, options WorkflowRunGetOptions) error {
	return r.Get(ctx, valuePtr)
}

type updateHandleImpl struct {
	workflowID string
	updateID   string
	client     *velocity.Client
}

func (h *updateHandleImpl) WorkflowID() string { return h.workflowID }
func (h *updateHandleImpl) UpdateID() string   { return h.updateID }
func (h *updateHandleImpl) RunID() string      { return "" }
func (h *updateHandleImpl) Get(ctx context.Context, valuePtr interface{}) error {
	// In the Velocity in-process model, updates are processed synchronously by the
	// worker's internal HTTP handler. By the time UpdateWorkflow returns, the update
	// handler has already completed. So we return immediately.
	// Polling for workflow completion would deadlock when updates are sent from
	// within the workflow's own concurrent actions.
	return nil
}

// ─── Nexus client implementation ────────────────────────────────────────────────

type nexusClientImpl struct {
	endpoint string
	service  string
	client   *velocity.Client
}

type nexusOperationFutureImpl struct {
	result interface{}
	err    error
}

func (f *nexusOperationFutureImpl) Get(ctx context.Context, valuePtr interface{}) error {
	if f.err != nil {
		return f.err
	}
	if valuePtr != nil && f.result != nil {
		data, err := json.Marshal(f.result)
		if err == nil {
			_ = json.Unmarshal(data, valuePtr)
		}
	}
	return nil
}

func (c *nexusClientImpl) ExecuteOperation(ctx context.Context, operation string, input interface{}, options StartNexusOperationOptions) (NexusOperationFuture, error) {
	result, err := c.client.Conn().ExecuteNexusOperation(ctx, &velocity.ExecuteNexusOperationRequest{
		Endpoint:  c.endpoint,
		Service:   c.service,
		Operation: operation,
		Input:     input,
	})
	if err != nil {
		return &nexusOperationFutureImpl{err: err}, nil
	}
	return &nexusOperationFutureImpl{result: result}, nil
}

// ─── Activity run implementation ─────────────────────────────────────────────────

type activityRunImpl struct {
	client     *velocity.Client
	activityID string
}

func (r *activityRunImpl) Get(ctx context.Context, valuePtr interface{}) error {
	// Poll for activity completion via workflow history
	if r.client == nil {
		return nil
	}
	for {
		events, err := r.client.GetHistory(ctx, r.activityID)
		if err != nil {
			// If history not available, return nil (activity may have completed)
			return nil
		}
		for _, e := range events {
			if e.EventType == "ACTIVITY_TASK_COMPLETED" && e.Attributes != nil {
				if valuePtr != nil {
					data, err := json.Marshal(e.Attributes)
					if err == nil {
						_ = json.Unmarshal(data, valuePtr)
					}
				}
				return nil
			}
			if e.EventType == "ACTIVITY_TASK_FAILED" {
				return fmt.Errorf("activity failed")
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// ─── Operator service implementation ─────────────────────────────────────────────

type operatorServiceImpl struct {
	client *velocity.Client
}

func (o *operatorServiceImpl) AddSearchAttributes(ctx context.Context, options interface{}) (interface{}, error) {
	attrs := map[string]string{}
	if optMap, ok := options.(map[string]interface{}); ok {
		for k, v := range optMap {
			attrs[k] = fmt.Sprintf("%v", v)
		}
	}
	err := o.client.Conn().AddSearchAttributes(ctx, &velocity.AddSearchAttributesRequest{
		Namespace:        o.client.Namespace(),
		SearchAttributes: attrs,
	})
	return struct{}{}, err
}

func (o *operatorServiceImpl) DeleteNamespace(ctx context.Context, options interface{}) (interface{}, error) {
	namespace := o.client.Namespace()
	if ns, ok := options.(string); ok {
		namespace = ns
	}
	err := o.client.Conn().DeleteNamespace(ctx, &velocity.DeleteNamespaceRequest{
		Namespace: namespace,
	})
	return struct{}{}, err
}

func (o *operatorServiceImpl) CreateNexusEndpoint(ctx context.Context, options interface{}) (interface{}, error) {
	name := ""
	if n, ok := options.(string); ok {
		name = n
	}
	err := o.client.Conn().CreateNexusEndpoint(ctx, &velocity.CreateNexusEndpointRequest{
		Name: name,
	})
	return struct{}{}, err
}

// ─── Workflow service implementation ─────────────────────────────────────────────

type workflowServiceImpl struct {
	client *velocity.Client
}

func (w *workflowServiceImpl) DescribeNamespace(ctx context.Context, request *workflowservice.DescribeNamespaceRequest) (*workflowservice.DescribeNamespaceResponse, error) {
	ns := request.Namespace
	if ns == "" {
		ns = w.client.Namespace()
	}
	_, err := w.client.Conn().DescribeNamespace(ctx, &velocity.DescribeNamespaceRequest{
		Namespace: ns,
	})
	if err != nil {
		return nil, err
	}
	return &workflowservice.DescribeNamespaceResponse{}, nil
}

func (w *workflowServiceImpl) RegisterNamespace(ctx context.Context, request *workflowservice.RegisterNamespaceRequest) (*workflowservice.RegisterNamespaceResponse, error) {
	retentionDays := int32(0)
	if request.WorkflowExecutionRetentionPeriod != nil {
		retentionDays = int32(request.WorkflowExecutionRetentionPeriod.AsDuration().Hours() / 24)
	}
	err := w.client.Conn().RegisterNamespace(ctx, &velocity.RegisterNamespaceRequest{
		Namespace:     request.Namespace,
		RetentionDays: retentionDays,
	})
	if err != nil {
		return nil, err
	}
	return &workflowservice.RegisterNamespaceResponse{}, nil
}

func (w *workflowServiceImpl) GetSystemInfo(ctx context.Context, request *workflowservice.GetSystemInfoRequest) (*workflowservice.GetSystemInfoResponse, error) {
	info, err := w.client.Conn().GetSystemInfo(ctx)
	if err != nil {
		return nil, err
	}
	return &workflowservice.GetSystemInfoResponse{
		ServerVersion: info.ServerVersion,
		Capabilities:  &workflowservice.GetSystemInfoResponse_Capabilities{},
	}, nil
}

func (w *workflowServiceImpl) ListWorkflowExecutions(ctx context.Context, request *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	results, err := w.client.Conn().ListWorkflowExecutions(ctx, &velocity.ListWorkflowExecutionsRequest{
		Namespace: w.client.Namespace(),
		Query:     request.Query,
	})
	if err != nil {
		return nil, err
	}
	_ = results
	return &workflowservice.ListWorkflowExecutionsResponse{}, nil
}

func (w *workflowServiceImpl) CountWorkflowExecutions(ctx context.Context, request *workflowservice.CountWorkflowExecutionsRequest) (*workflowservice.CountWorkflowExecutionsResponse, error) {
	count, err := w.client.Conn().CountWorkflowExecutions(ctx, &velocity.CountWorkflowExecutionsRequest{
		Namespace: w.client.Namespace(),
		Query:     request.Query,
	})
	if err != nil {
		return &workflowservice.CountWorkflowExecutionsResponse{Count: 0}, nil
	}
	return &workflowservice.CountWorkflowExecutionsResponse{Count: count}, nil
}

func (w *workflowServiceImpl) GetWorkflowExecutionHistory(ctx context.Context, request *workflowservice.GetWorkflowExecutionHistoryRequest) (*workflowservice.GetWorkflowExecutionHistoryResponse, error) {
	workflowID := ""
	if request.Execution != nil {
		workflowID = request.Execution.WorkflowId
	}
	events, err := w.client.GetHistory(ctx, workflowID)
	if err != nil {
		return nil, err
	}
	// Convert to protobuf history events
	pbEvents := make([]*history.HistoryEvent, 0, len(events))
	for range events {
		pbEvents = append(pbEvents, &history.HistoryEvent{})
	}
	return &workflowservice.GetWorkflowExecutionHistoryResponse{
		History: &history.History{Events: pbEvents},
	}, nil
}

func (w *workflowServiceImpl) StartBatchOperation(ctx context.Context, request *workflowservice.StartBatchOperationRequest) (*workflowservice.StartBatchOperationResponse, error) {
	_, err := w.client.Conn().StartBatchOperation(ctx, &velocity.StartBatchOperationRequest{
		Namespace: request.Namespace,
		Query:     request.VisibilityQuery,
		Reason:    request.JobId,
	})
	if err != nil {
		return nil, err
	}
	return &workflowservice.StartBatchOperationResponse{}, nil
}

func (w *workflowServiceImpl) DescribeBatchOperation(ctx context.Context, request *workflowservice.DescribeBatchOperationRequest) (*workflowservice.DescribeBatchOperationResponse, error) {
	_, err := w.client.DescribeBatchOperation(ctx, request.JobId)
	if err != nil {
		return nil, err
	}
	return &workflowservice.DescribeBatchOperationResponse{}, nil
}

// resolveWorkflowType converts a workflow type parameter to a string name.
// Supports: string, *string, func, or any type with a String() method.
func resolveWorkflowType(workflowType interface{}) string {
	if workflowType == nil {
		return ""
	}
	switch v := workflowType.(type) {
	case string:
		return v
	case *string:
		if v != nil {
			return *v
		}
		return ""
	default:
		// For function types, use the function name
		rv := reflect.ValueOf(workflowType)
		if rv.Kind() == reflect.Func {
			name := reflect.TypeOf(workflowType).Name()
			if name != "" {
				return name
			}
			// Anonymous function - use type name
			return fmt.Sprintf("%T", workflowType)
		}
		return fmt.Sprintf("%v", workflowType)
	}
}
