package velocity

import (
	"context"
	"time"
)

// Context is the workflow execution context providing durable execution primitives.
// It is the primary API surface used from within workflow functions.
type Context interface {
	// Done returns a channel that's closed when the workflow is cancelled.
	Done() <-chan struct{}
	// Err returns the cancellation error, if any.
	Err() error
	// Go spawns a child coroutine within the workflow.
	Go(fn func(ctx Context))
	// Logger returns the workflow logger.
	Logger() Logger

	// ─── Info ──────────────────────────────────────────────────────────────
	// GetInfo returns workflow execution info.
	GetInfo() *WorkflowInfo
	// GetWorkflowInfo returns extended workflow info (including timeouts).
	GetWorkflowInfo() *WorkflowExecutionInfo

	// ─── Activities ────────────────────────────────────────────────────────
	// ExecuteActivity schedules an activity and returns a Future.
	ExecuteActivity(activityType interface{}, args ...interface{}) Future
	// ExecuteLocalActivity schedules a local activity and returns a Future.
	ExecuteLocalActivity(activityType interface{}, args ...interface{}) Future
	// WithActivityOptions returns a child context with activity options set.
	WithActivityOptions(opts ActivityOptions) Context
	// WithLocalActivityOptions returns a child context with local activity options set.
	WithLocalActivityOptions(opts LocalActivityOptions) Context

	// ─── Child Workflows ───────────────────────────────────────────────────
	// WithChildOptions returns a child context with child workflow options set.
	WithChildOptions(opts ChildWorkflowOptions) Context
	// ExecuteChildWorkflow starts a child workflow and returns a ChildWorkflowFuture.
	ExecuteChildWorkflow(workflowType string, args ...interface{}) ChildWorkflowFuture

	// ─── Timers ────────────────────────────────────────────────────────────
	// Sleep pauses the workflow for the given duration.
	Sleep(d time.Duration) error

	// ─── Signals & Queries ─────────────────────────────────────────────────
	// GetSignalChannel returns a Channel for the named signal.
	GetSignalChannel(name string) Channel
	// SetQueryHandler registers a query handler.
	SetQueryHandler(queryType string, handler interface{}) error
	// SetUpdateHandler registers an update handler.
	SetUpdateHandler(updateName string, handler interface{}) error

	// ─── Channels & Futures ────────────────────────────────────────────────
	// NewChannel creates a new named channel.
	NewChannel() Channel
	// NewFuture creates a new future with a setter.
	NewFuture() (Future, FutureSetter)

	// ─── Await ─────────────────────────────────────────────────────────────
	// Await blocks until the condition returns true.
	Await(condition func() bool) error
	// AwaitWithTimeout blocks until condition is true or timeout expires.
	AwaitWithTimeout(timeout time.Duration, condition func() bool) (bool, error)

	// ─── State ─────────────────────────────────────────────────────────────
	// UpsertSearchAttributes sets search attributes on the workflow.
	UpsertSearchAttributes(attributes interface{}) error
	// UpsertMemo sets memo key-value pairs on the workflow.
	UpsertMemo(memo interface{}) error

	// ─── Versioning ────────────────────────────────────────────────────────
	// GetVersion returns the version for a change ID.
	GetVersion(changeID string, minSupported int, maxSupported int) int

	// ─── External Workflows ────────────────────────────────────────────────
	// SignalExternalWorkflow sends a signal to another workflow.
	SignalExternalWorkflow(workflowID, runID, signalName string, arg interface{}) error

	// ─── Cancellation ──────────────────────────────────────────────────────
	// WithCancel returns a child context with a cancel function.
	WithCancel() (Context, context.CancelFunc)

	// ─── Heartbeat ─────────────────────────────────────────────────────────
	// RecordHeartbeat records activity heartbeat progress.
	RecordHeartbeat(details ...interface{})

	// ─── Relay / Nexus ─────────────────────────────────────────────────────
	// NewRelayClient creates a relay client for nexus operations.
	NewRelayClient(endpoint, service string) *RelayClient
}

// WorkflowInfo contains information about the running workflow execution.
type WorkflowInfo struct {
	WorkflowExecution WorkflowExecution
	WorkflowType      string
	TaskQueue         string
	Namespace         string
	Attempt           int32
}

// WorkflowExecutionInfo extends WorkflowInfo with timeout and other config.
type WorkflowExecutionInfo struct {
	WorkflowExecution       WorkflowExecution
	WorkflowType            string
	TaskQueue               string
	Namespace               string
	WorkflowExecutionTimeout time.Duration
	WorkflowRunTimeout       time.Duration
	WorkflowTaskTimeout      time.Duration
	Attempt                 int32
}

// Logger is the workflow-safe logger interface.
type Logger interface {
	Debug(msg string, keyvals ...interface{})
	Info(msg string, keyvals ...interface{})
	Warn(msg string, keyvals ...interface{})
	Error(msg string, keyvals ...interface{})
}

// Future represents the result of an asynchronous operation.
type Future interface {
	// Get blocks until the result is ready, then populates valuePtr.
	Get(ctx Context, valuePtr interface{}) error
	// IsDone returns true if the result is ready.
	IsDone() bool
}

// FutureSetter allows setting the result of a Future.
type FutureSetter interface {
	Set(value interface{}, err error)
}

// Channel is a durable channel for workflow communication.
type Channel interface {
	// Send sends a value on the channel.
	Send(ctx Context, v interface{})
	// Receive receives a value from the channel.
	Receive(ctx Context, valuePtr interface{}) (more bool)
	// ReceiveAsync tries to receive without blocking.
	ReceiveAsync(valuePtr interface{}) (ok bool)
	// Close closes the channel.
	Close()
}

// ChildWorkflowFuture represents a child workflow execution.
type ChildWorkflowFuture interface {
	Future
	// GetChildWorkflowExecution returns a future for the child workflow start.
	GetChildWorkflowExecution() Future
	// SignalChildWorkflow sends a signal to the child workflow.
	SignalChildWorkflow(ctx Context, signalName string, data interface{}) error
}

// RelayOperationFuture represents a relay/nexus operation future.
type RelayOperationFuture interface {
	Future
}

// StartWorkflowOptions contains options for starting a workflow execution.
type StartWorkflowOptions struct {
	ID                 string
	TaskQueue          string
	WorkflowType       string
	Input              interface{}
	ExecutionTimeout   time.Duration
	RunTimeout         time.Duration
	TaskTimeout        time.Duration
	RetryPolicy        *RetryPolicy
	Memo               map[string]interface{}
	SearchAttributes   map[string]interface{}
}

// LocalActivityOptions contains options for executing a local activity.
type LocalActivityOptions struct {
	ScheduleToCloseTimeout time.Duration
	StartToCloseTimeout    time.Duration
	ScheduleToStartTimeout time.Duration
	RetryPolicy            *RetryPolicy
}

// RelayOperationOptions contains options for relay/nexus operations.
type RelayOperationOptions struct {
	ScheduleToCloseTimeout time.Duration
}

// Priority represents workflow or activity priority.
type Priority struct {
	PriorityKey    int
	FairnessKey    string
	FairnessWeight float64
}

// ApplicationError is a workflow-safe application error.
type ApplicationError struct {
	Message    string
	Type       string
	NonRetryable bool
	Cause      error
}

func (e *ApplicationError) Error() string {
	if e.Type != "" {
		return e.Type + ": " + e.Message
	}
	return e.Message
}

// NewApplicationError creates a new application error.
func NewApplicationError(message string, errType string, cause ...error) *ApplicationError {
	err := &ApplicationError{Message: message, Type: errType}
	if len(cause) > 0 {
		err.Cause = cause[0]
	}
	return err
}

// CanceledError is returned when a workflow or activity is cancelled.
type CanceledError struct {
	Message string
}

func (e *CanceledError) Error() string {
	return "canceled: " + e.Message
}

// ContinueAsNewError is returned to continue a workflow as a new execution.
type ContinueAsNewError struct {
	WorkflowType string
	TaskQueue    string
	Input        interface{}
}

func (e *ContinueAsNewError) Error() string {
	return "continue as new: " + e.WorkflowType
}

// NewContinueAsNewError creates a continue-as-new error.
func NewContinueAsNewError(ctx Context, workflowType string, args ...interface{}) *ContinueAsNewError {
	var input interface{}
	if len(args) == 1 {
		input = args[0]
	} else if len(args) > 1 {
		input = args
	}
	return &ContinueAsNewError{
		WorkflowType: workflowType,
		Input:        input,
	}
}

// UpdateHandlerOptions contains options for registering an update handler.
type UpdateHandlerOptions struct {
	Validator interface{}
}

// HeartbeatTimeout is returned when an activity heartbeat times out.
type HeartbeatTimeout struct {
	Message string
}

func (e *HeartbeatTimeout) Error() string {
	return "heartbeat timeout: " + e.Message
}

// SearchAttribute represents a typed search attribute.
type SearchAttribute struct {
	Key    string
	Value  interface{}
}

// SearchAttributeKey is a typed key for search attributes.
type SearchAttributeKey struct {
	Name string
	Type string
}

// NewSearchAttributeKeyString creates a string-typed search attribute key.
func NewSearchAttributeKeyString(name string) SearchAttributeKey {
	return SearchAttributeKey{Name: name, Type: "string"}
}

// ValueSet creates a search attribute with the given value.
func (k SearchAttributeKey) ValueSet(value interface{}) SearchAttribute {
	return SearchAttribute{Key: k.Name, Value: value}
}

// SearchAttributes is a collection of search attributes.
type SearchAttributes struct {
	attrs []SearchAttribute
}

// NewSearchAttributes creates a new SearchAttributes collection.
func NewSearchAttributes(attrs ...SearchAttribute) SearchAttributes {
	return SearchAttributes{attrs: attrs}
}

// RelayClient provides access to relay/nexus operations.
type RelayClient struct {
	Endpoint string
	Service  string
}

// Execute starts a relay/nexus operation and returns a future.
func (rc *RelayClient) Execute(operation string, input interface{}, opts RelayOperationOptions) RelayOperationFuture {
	return &compatRelayOperationFuture{}
}

// compatRelayOperationFuture is a stub RelayOperationFuture for relay operations.
type compatRelayOperationFuture struct {
	result interface{}
	err    error
	done   bool
}

func (f *compatRelayOperationFuture) Get(ctx Context, valuePtr interface{}) error {
	if f.err != nil {
		return f.err
	}
	return nil
}

func (f *compatRelayOperationFuture) IsDone() bool {
	return f.done
}

// ─── Package-level workflow functions ──────────────────────────────────────────

// ExecuteActivity schedules an activity from within a workflow.
func ExecuteActivity(ctx Context, activityType interface{}, args ...interface{}) Future {
	return ctx.ExecuteActivity(activityType, args...)
}

// ExecuteChildWorkflow starts a child workflow.
func ExecuteChildWorkflow(ctx Context, workflowType string, args ...interface{}) ChildWorkflowFuture {
	return ctx.ExecuteChildWorkflow(workflowType, args...)
}

// SetQueryHandler registers a query handler for the given query type.
func SetQueryHandler(ctx Context, queryType string, handler interface{}) error {
	return ctx.SetQueryHandler(queryType, handler)
}

// SetUpdateHandlerWithOptions registers an update handler with options.
func SetUpdateHandlerWithOptions(ctx Context, updateName string, handler interface{}, opts UpdateHandlerOptions) error {
	return ctx.SetUpdateHandler(updateName, handler)
}

// DefaultVersion is the default version for GetVersion calls.
const DefaultVersion = -1
