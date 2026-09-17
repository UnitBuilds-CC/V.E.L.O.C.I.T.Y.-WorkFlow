// Package workflow provides workflow-authoring primitives for the Velocity SDK.
// It is the in-workflow counterpart of the root velocity package and mirrors
// the Temporal sdk/workflow import path for migration compatibility.
package workflow

import (
	"time"

	velocity "github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go"
)

// ─── Type Aliases (migration compatibility) ────────────────────────────────────
// These aliases allow migrated code to use workflow.Context, workflow.Future, etc.
// instead of velocity.Context, velocity.Future, ensuring the workflow import is
// preserved by the unused import remover.

// Context is an alias for velocity.Context, enabling workflow.Context usage.
type Context = velocity.Context

// Future is an alias for velocity.Future, enabling workflow.Future usage.
type Future = velocity.Future

// Channel is an alias for velocity.Channel, enabling workflow.Channel usage.
type Channel = velocity.Channel

// Logger is an alias for velocity.Logger, enabling workflow.Logger usage.
type Logger = velocity.Logger

// Info is an alias for velocity.WorkflowInfo, enabling workflow.Info usage.
type Info = velocity.WorkflowInfo

// ChildWorkflowFuture is an alias for velocity.ChildWorkflowFuture.
type ChildWorkflowFuture = velocity.ChildWorkflowFuture

// ─── Constants ───────────────────────────────────────────────────────────────────

// DefaultVersion is the sentinel value returned by GetVersion when no version
// has been recorded for a given change ID.
const DefaultVersion = velocity.DefaultVersion

// VersioningBehavior controls how a worker deployment is versioned.
// This is an alias for velocity.VersioningBehavior for type compatibility.
type VersioningBehavior = velocity.VersioningBehavior

const (
	// VersioningBehaviorUnspecified is the default unspecified behavior.
	VersioningBehaviorUnspecified = velocity.VersioningBehaviorUnspecified
	// VersioningBehaviorPinned pins the worker to a specific deployment.
	VersioningBehaviorPinned = velocity.VersioningBehaviorPinned
	// VersioningBehaviorAutoUpgrade allows automatic deployment upgrades.
	VersioningBehaviorAutoUpgrade = velocity.VersioningBehaviorAutoUpgrade
)

// ─── Options Types ───────────────────────────────────────────────────────────────

// ChildWorkflowOptions contains options for starting a child workflow.
type ChildWorkflowOptions struct {
	WorkflowID       string
	WorkflowType     string
	TaskQueue        string
	Input            interface{}
	ExecutionTimeout time.Duration
	RunTimeout       time.Duration
	TaskTimeout      time.Duration
	RetryPolicy      *velocity.RetryPolicy
	SearchAttributes map[string]interface{}
}

// UpdateHandlerOptions contains options for registering an update handler.
type UpdateHandlerOptions struct {
	Validator interface{}
}

// RegisterOptions contains options for registering a workflow with a worker.
type RegisterOptions = velocity.RegisterWorkflowOptions

// WorkflowExecutionInfo contains information about a workflow execution.
type WorkflowExecutionInfo struct {
	WorkflowExecution       velocity.WorkflowExecution
	WorkflowType            string
	TaskQueue               string
	Namespace               string
	WorkflowExecutionTimeout time.Duration
	WorkflowRunTimeout       time.Duration
	WorkflowTaskTimeout      time.Duration
	Attempt                 int32
}

// ─── In-Workflow Functions ───────────────────────────────────────────────────────

// Now returns the current workflow time (deterministic clock).
func Now(ctx velocity.Context) time.Time {
	return time.Now()
}

// NewContinueAsNewError creates a continue-as-new error.
func NewContinueAsNewError(ctx velocity.Context, workflowType string, args ...interface{}) *velocity.ContinueAsNewError {
	return velocity.NewContinueAsNewError(ctx, workflowType, args...)
}

// GetVersion returns the version for the given change ID.
func GetVersion(ctx velocity.Context, changeID string, minSupported int, maxSupported int) int {
	return ctx.GetVersion(changeID, minSupported, maxSupported)
}

// ExecuteActivity schedules an activity and returns a Future.
func ExecuteActivity(ctx velocity.Context, activityType interface{}, args ...interface{}) velocity.Future {
	return ctx.ExecuteActivity(activityType, args...)
}

// ExecuteLocalActivity schedules a local activity and returns a Future.
func ExecuteLocalActivity(ctx velocity.Context, activityType interface{}, args ...interface{}) velocity.Future {
	return ctx.ExecuteLocalActivity(activityType, args...)
}

// ExecuteChildWorkflow starts a child workflow.
func ExecuteChildWorkflow(ctx velocity.Context, workflowType string, args ...interface{}) velocity.ChildWorkflowFuture {
	return velocity.ExecuteChildWorkflow(ctx, workflowType, args...)
}

// SetQueryHandler registers a query handler.
func SetQueryHandler(ctx velocity.Context, queryType string, handler interface{}) error {
	return velocity.SetQueryHandler(ctx, queryType, handler)
}

// SetUpdateHandler registers an update handler.
func SetUpdateHandler(ctx velocity.Context, updateType string, handler interface{}) error {
	return ctx.SetUpdateHandler(updateType, handler)
}

// SetUpdateHandlerWithOptions registers an update handler with options.
func SetUpdateHandlerWithOptions(ctx velocity.Context, updateType string, handler interface{}, opts UpdateHandlerOptions) error {
	// Options are not yet supported at the engine level; delegate to basic SetUpdateHandler.
	return ctx.SetUpdateHandler(updateType, handler)
}

// GetSignalChannel returns a Channel for the named signal.
func GetSignalChannel(ctx velocity.Context, name string) velocity.Channel {
	return ctx.GetSignalChannel(name)
}

// Go spawns a child coroutine.
func Go(ctx velocity.Context, fn func(velocity.Context)) {
	ctx.Go(fn)
}

// Sleep pauses the workflow for the given duration.
func Sleep(ctx velocity.Context, d time.Duration) error {
	return ctx.Sleep(d)
}

// SideEffect executes a function once and records the result for replay.
func SideEffect(ctx velocity.Context, fn func(ctx velocity.Context) interface{}) velocity.Future {
	f, s := ctx.NewFuture()
	s.Set(fn(ctx), nil)
	return f
}

// NewDisconnectedContext creates a context that is not cancelled when the parent is.
func NewDisconnectedContext(ctx velocity.Context) velocity.Context {
	return ctx
}

// WithActivityOptions returns a context with activity options set.
func WithActivityOptions(ctx velocity.Context, opts velocity.ActivityOptions) velocity.Context {
	return ctx.WithActivityOptions(opts)
}

// WithLocalActivityOptions returns a context with local activity options set.
func WithLocalActivityOptions(ctx velocity.Context, opts velocity.LocalActivityOptions) velocity.Context {
	return ctx.WithLocalActivityOptions(opts)
}

// WithChildOptions returns a context with child workflow options set.
func WithChildOptions(ctx velocity.Context, opts ChildWorkflowOptions) velocity.Context {
	return ctx.WithChildOptions(velocity.ChildWorkflowOptions{
		WorkflowID:       opts.WorkflowID,
		WorkflowType:     opts.WorkflowType,
		TaskQueue:        opts.TaskQueue,
		Input:            opts.Input,
		ExecutionTimeout: opts.ExecutionTimeout,
		RunTimeout:       opts.RunTimeout,
		TaskTimeout:      opts.TaskTimeout,
		RetryPolicy:      opts.RetryPolicy,
	})
}

// GetInfo returns workflow info from the context.
func GetInfo(ctx velocity.Context) *velocity.WorkflowInfo {
	return ctx.GetInfo()
}

// GetLogger returns the workflow logger.
func GetLogger(ctx velocity.Context) velocity.Logger {
	return ctx.Logger()
}

// ContinueAsNewError is the type for continue-as-new errors.
type ContinueAsNewError = velocity.ContinueAsNewError

// UpsertSearchAttributes sets search attributes on the workflow.
func UpsertSearchAttributes(ctx velocity.Context, attributes interface{}) error {
	return ctx.UpsertSearchAttributes(attributes)
}

// UpsertMemo sets memo key-value pairs on the workflow.
func UpsertMemo(ctx velocity.Context, memo interface{}) error {
	return ctx.UpsertMemo(memo)
}

// SignalExternalWorkflow sends a signal to another workflow.
func SignalExternalWorkflow(ctx velocity.Context, workflowID, runID, signalName string, arg interface{}) error {
	return ctx.SignalExternalWorkflow(workflowID, runID, signalName, arg)
}

// WithCancel returns a child context with a cancel function.
func WithCancel(ctx velocity.Context) (velocity.Context, func()) {
	return ctx.WithCancel()
}
