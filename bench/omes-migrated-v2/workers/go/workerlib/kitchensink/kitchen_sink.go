package kitchensink

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"sync"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/temporalio/omes/loadgen/kitchensink"
	"go.temporal.io/api/common/v1"
	"github.com/velocity-workflow/sdk-go/activity"
	"github.com/velocity-workflow/sdk-go/client"
	velocity "github.com/velocity-workflow/sdk-go"
	"github.com/velocity-workflow/sdk-go/relay"
	"github.com/velocity-workflow/sdk-go/workflow"
	"google.golang.org/protobuf/encoding/protojson"
)

const KitchenSinkServiceName = "kitchen-sink"

type ClientActivities struct {
	Client client.Client
}

func (ca *ClientActivities) ExecuteClientActivity(ctx context.Context, clientActivity *kitchensink.ExecuteActivityAction_ClientActivity) error {
	info := activity.GetInfo(ctx)
	executor := &kitchensink.ClientActionsExecutor{
		Client:    ca.Client,
		Namespace: info.WorkflowNamespace,
		WorkflowOptions: client.StartWorkflowOptions{
			ID:        info.WorkflowExecution.WorkflowID,
			TaskQueue: info.TaskQueue,
		},
		WorkflowType:  "kitchenSink",
		WorkflowInput: &kitchensink.WorkflowInput{},
	}
	return executor.ExecuteClientSequence(ctx, clientActivity.ClientSequence)
}

type KSWorkflowState struct {
	workflowState  *kitchensink.WorkflowState
	pendingActions []velocity.Future
}

func KitchenSinkWorkflow(ctx workflow.Context, params *kitchensink.WorkflowInput) (*common.Payload, error) {
	ctx.Logger().Debug("Started kitchen sink workflow")

	state := KSWorkflowState{
		workflowState: &kitchensink.WorkflowState{},
	}

	if params != nil {
		// If ExpectedSignalCount is provided but no explicit IDs, generate them
		if len(params.ExpectedSignalIds) == 0 && params.ExpectedSignalCount > 0 {
			params.ExpectedSignalIds = make([]int32, params.ExpectedSignalCount)
			for i := int32(0); i < params.ExpectedSignalCount; i++ {
				params.ExpectedSignalIds[i] = i + 1
			}
		}
	}

	// Setup query handler.
	queryErr := workflow.SetQueryHandler(ctx, "report_state",
		func(input any) (*kitchensink.WorkflowState, error) {
			return state.workflowState, nil
		})
	if queryErr != nil {
		return nil, queryErr
	}

	// Setup update handler.
	updateErr := workflow.SetUpdateHandlerWithOptions(ctx, "do_actions_update",
		func(ctx workflow.Context, actions *kitchensink.DoActionsUpdate) (rval any, err error) {
			payload, err := state.handleActionSet(ctx, actions.GetDoActions())
			if payload != nil {
				return payload, err
			}
			return state.workflowState, err
		}, workflow.UpdateHandlerOptions{
			Validator: func(ctx workflow.Context, actions *kitchensink.DoActionsUpdate) error {
				if actions.GetRejectMe() != nil {
					return errors.New("rejected")
				}
				return nil
			},
		})
	if updateErr != nil {
		return nil, updateErr
	}

	// Setup signal handler.
	signalActionsChan := ctx.GetSignalChannel("do_actions_signal")
	retOrErrChan := ctx.NewChannel()
	ctx.Go( func(ctx workflow.Context) {
		for {
			// Receive raw signal data. The signal data arrives as Go JSON (PascalCase
			// keys) after traversing the bench-server and worker HTTP endpoints.
			// We must handle both Go JSON and proto JSON formats, and both the
			// full DoSignal message and the oneof case value directly.
			var rawSignal interface{}
			more := signalActionsChan.Receive(ctx, &rawSignal)
			if !more {
				return
			}

			actionSet := deserializeSignalActions(rawSignal)

			ctx.Go( func(ctx workflow.Context) {
				ret, err := state.handleActionSet(ctx, actionSet)
				if ret != nil || err != nil {
					retOrErrChan.Send(ctx, ReturnOrErr{ret, err})
				}
			})
		}
	})

	// Handle initial set.
	var initialRetOrErr *ReturnOrErr
	if params != nil && params.InitialActions != nil {
		for _, actionSet := range params.InitialActions {
			if ret, err := state.handleActionSet(ctx, actionSet); ret != nil || err != nil {
				ctx.Logger().Debug("Got return/error from initial actions", "ret", ret, "err", err, "actionSet", actionSet)
				// If there's an error, return immediately without waiting for signals
				if err != nil {
					return ret, err
				}
				// Otherwise, store the return value to use later
				initialRetOrErr = &ReturnOrErr{ret, err}
			}
		}
	}

	var retOrErr ReturnOrErr
	// If we got a return value from initial actions, use it
	if initialRetOrErr != nil {
		retOrErr = *initialRetOrErr
	} else {
		// Otherwise wait for return/error from signals
		for {
			retOrErrChan.Receive(ctx, &retOrErr)
			ctx.Logger().Info("Received return/error from signal", "retOrErr", retOrErr)
			if retOrErr.retme != nil || retOrErr.err != nil {
				break
			}
		}
	}

	// If there's an error, return immediately without waiting for signals
	if retOrErr.err != nil {
		return retOrErr.retme, retOrErr.err
	}

	// Only wait for signals if we're expecting any
	if params != nil && len(params.ExpectedSignalIds) > 0 {
		// Calculate timeout - use WorkflowExecutionTimeout if set, otherwise a reasonable default
		timeout := ctx.GetWorkflowInfo().WorkflowExecutionTimeout - (10 * time.Second)
		if timeout <= 0 {
			// If no WorkflowExecutionTimeout or it's too short, use a default
			timeout = 1 * time.Minute
		}

		// Wait for all signals to arrive or an error indicating early termination
		var missingSignals []int32
		ok, err := ctx.AwaitWithTimeout(
			timeout,
			func() bool {
				missingSignals = validateAllSignalsReceived(params)
				if len(missingSignals) > 0 {
					return false
				}
				return true
			})
		if err != nil || !ok {
			if !ok {
				err = fmt.Errorf("timeout waiting for all signals before deadline, missing signals: %v, err: %w", missingSignals, err)
			}
			return nil, fmt.Errorf("failed waiting for signals, missing signals: %v, err: %w", missingSignals, err)
		}
	}

	return retOrErr.retme, nil
}

// tryUnmarshalActionSet attempts to unmarshal an ActionSet from JSON data,
// trying protojson first (proto field names) then converting Go JSON (PascalCase)
// to proto JSON (snake_case) before retrying.
func tryUnmarshalActionSet(data []byte) *kitchensink.ActionSet {
	var as kitchensink.ActionSet
	if err := protojson.Unmarshal(data, &as); err == nil {
		return &as
	}
	// Try converting Go JSON (PascalCase) to proto JSON (snake_case)
	var raw interface{}
	if json.Unmarshal(data, &raw) == nil {
		converted := velocity.ConvertGoJSONToProtoJSON(raw, &as)
		if convertedBytes, cerr := json.Marshal(converted); cerr == nil {
			if err := protojson.Unmarshal(convertedBytes, &as); err == nil {
				return &as
			}
		}
	}
	// Last resort: standard Go JSON
	var as2 kitchensink.ActionSet
	if err := json.Unmarshal(data, &as2); err == nil {
		return &as2
	}
	return nil
}

// deserializeSignalActions extracts the ActionSet from raw signal data.
// The signal data may arrive in several formats after HTTP transport:
//   - As a DoSignal oneof case: {"DoActions": {...}} or {"DoActionsInMain": {...}}
//   - As a full DoSignal message: {"DoSignalActions": {"DoActions": {...}}}
//   - With either Go JSON (PascalCase) or proto JSON (snake_case) field names
func deserializeSignalActions(rawSignal interface{}) *kitchensink.ActionSet {
	if rawSignal == nil {
		return nil
	}
	data, err := json.Marshal(rawSignal)
	if err != nil {
		return nil
	}

	// Strategy 1: Try as the oneof case DoSignal_DoSignalActions directly (proto JSON)
	var oneofCase kitchensink.DoSignal_DoSignalActions
	if err := protojson.Unmarshal(data, &oneofCase); err == nil {
		if as := oneofCase.GetDoActionsInMain(); as != nil {
			return as
		}
		if as := oneofCase.GetDoActions(); as != nil {
			return as
		}
	}
	// Strategy 1b: Try oneof case with Go JSON → proto JSON conversion
	if json.Unmarshal(data, &oneofCase) != nil {
		var raw interface{}
		if json.Unmarshal(data, &raw) == nil {
			converted := velocity.ConvertGoJSONToProtoJSON(raw, &oneofCase)
			if convertedBytes, cerr := json.Marshal(converted); cerr == nil {
				if protojson.Unmarshal(convertedBytes, &oneofCase) == nil {
					if as := oneofCase.GetDoActionsInMain(); as != nil {
						return as
					}
					if as := oneofCase.GetDoActions(); as != nil {
						return as
					}
				}
			}
		}
	}

	// Strategy 2: Try as a Go JSON map, extract inner ActionSet by key
	var goOneof map[string]json.RawMessage
	if err := json.Unmarshal(data, &goOneof); err == nil {
		for _, key := range []string{"DoActions", "do_actions"} {
			if raw, ok := goOneof[key]; ok {
				if as := tryUnmarshalActionSet(raw); as != nil {
					return as
				}
			}
		}
		for _, key := range []string{"DoActionsInMain", "do_actions_in_main"} {
			if raw, ok := goOneof[key]; ok {
				if as := tryUnmarshalActionSet(raw); as != nil {
					return as
				}
			}
		}
	}

	// Strategy 3: Try as the full DoSignal message (proto JSON)
	var fullSignal kitchensink.DoSignal
	if err := protojson.Unmarshal(data, &fullSignal); err == nil {
		if actions := fullSignal.GetDoSignalActions(); actions != nil {
			if as := actions.GetDoActionsInMain(); as != nil {
				return as
			}
			if as := actions.GetDoActions(); as != nil {
				return as
			}
		}
	}
	// Strategy 3b: Full DoSignal with Go JSON → proto JSON conversion
	{
		var raw interface{}
		if json.Unmarshal(data, &raw) == nil {
			converted := velocity.ConvertGoJSONToProtoJSON(raw, &fullSignal)
			if convertedBytes, cerr := json.Marshal(converted); cerr == nil {
				if protojson.Unmarshal(convertedBytes, &fullSignal) == nil {
					if actions := fullSignal.GetDoSignalActions(); actions != nil {
						if as := actions.GetDoActionsInMain(); as != nil {
							return as
						}
						if as := actions.GetDoActions(); as != nil {
							return as
						}
					}
				}
			}
		}
	}

	return nil
}

func (ws *KSWorkflowState) handleActionSet(
	ctx workflow.Context,
	set *kitchensink.ActionSet,
) (returnValue *common.Payload, err error) {
	if set == nil {
		return nil, nil
	}
	// If these are non-concurrent, just execute and return if requested
	if !set.Concurrent {
		for _, action := range set.Actions {
			if returnValue, err = ws.handleAction(ctx, action); returnValue != nil || err != nil {
				return
			}
		}
		return
	}
	// With a concurrent set, we'll use a coroutine for each, only updating the
	// return values if we should return, then awaiting on that or completion.
	// Use a mutex to protect shared state accessed by concurrent goroutines.
	var mu sync.Mutex
	var actionsCompleted int
	for _, action := range set.Actions {
		ctx.Go( func(ctx workflow.Context) {
			if maybeReturnValue, maybeErr := ws.handleAction(ctx, action); maybeReturnValue != nil || maybeErr != nil {
				mu.Lock()
				returnValue, err = maybeReturnValue, maybeErr
				mu.Unlock()
			}
			mu.Lock()
			actionsCompleted++
			mu.Unlock()
		})
	}
	awaitErr := ctx.Await( func() bool {
		mu.Lock()
		defer mu.Unlock()
		return (returnValue != nil || err != nil) || actionsCompleted == len(set.Actions)
	})
	if awaitErr != nil {
		return nil, fmt.Errorf("failed waiting on actions: %w", err)
	}
	return
}

// validateAllSignalsReceived checks if all expected signals have been received
// and returns the list of missing signal IDs if any are missing.
func validateAllSignalsReceived(params *kitchensink.WorkflowInput) []int32 {
	if params != nil && len(params.ExpectedSignalIds) > 0 {
		return params.ExpectedSignalIds
	}
	return nil
}

// isSignalAlreadyReceived checks if a signal has already been received (for deduplication).
func isSignalAlreadyReceived(params *kitchensink.WorkflowInput, signalID int32) bool {
	if params == nil {
		return true
	}
	// If the signal ID is not in the expected list, it means we already processed it
	return !slices.Contains(params.ExpectedSignalIds, signalID)
}

// handleSignalDeduplication removes a received signal ID from the expected list.
func handleSignalDeduplication(params *kitchensink.WorkflowInput, signalID int32) {
	if params == nil {
		return
	}
	// Remove the signal ID from the expected slice
	for i, id := range params.ExpectedSignalIds {
		if id == signalID {
			// Remove by swapping with last element and truncating
			params.ExpectedSignalIds[i] = params.ExpectedSignalIds[len(params.ExpectedSignalIds)-1]
			params.ExpectedSignalIds = params.ExpectedSignalIds[:len(params.ExpectedSignalIds)-1]
			return
		}
	}
}

func (ws *KSWorkflowState) handleAction(
	ctx workflow.Context,
	action *kitchensink.Action,
) (*common.Payload, error) {
	if rr := action.GetReturnResult(); rr != nil {
		return rr.ReturnThis, nil
	} else if re := action.GetReturnError(); re != nil {
		return nil, velocity.NewApplicationError(re.Failure.Message, "")
	} else if can := action.GetContinueAsNew(); can != nil {
		return nil, workflow.NewContinueAsNewError(ctx, "kitchenSink", can.GetArguments()[0])
	} else if timer := action.GetTimer(); timer != nil {
		return nil, withAwaitableChoice(ctx, ws, func(ctx workflow.Context) velocity.Future {
			fut, setter := ctx.NewFuture()
			ctx.Go( func(ctx workflow.Context) {
				_ = ctx.Sleep( time.Duration(timer.Milliseconds)*time.Millisecond)
				setter.Set(struct{}{}, nil)
			})
			return fut
		}, timer.AwaitableChoice)
	} else if act := action.GetExecActivity(); act != nil {
		return nil, launchActivity(ctx, ws, action.GetExecActivity())
	} else if child := action.GetExecChildWorkflow(); child != nil {
		// Use name if present, otherwise use this one
		childType := "kitchenSink"
		if child.WorkflowType != "" {
			childType = child.WorkflowType
		}
		var searchAttributes map[string]any
		if child.SearchAttributes != nil {
			searchAttributes = make(map[string]any)
			for k, v := range child.SearchAttributes {
				searchAttributes[k] = v
			}
		}
		cCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID:       child.WorkflowId,
			SearchAttributes: searchAttributes,
		})
		err := withAwaitableChoiceCustom(ctx, ws, func(ctx workflow.Context) velocity.ChildWorkflowFuture {
			return workflow.ExecuteChildWorkflow(cCtx, childType, child.GetInput()[0])
		}, child.AwaitableChoice,
			func(ctx workflow.Context, fut velocity.ChildWorkflowFuture) error {
				return fut.GetChildWorkflowExecution().Get(ctx, nil)
			},
			func(ctx workflow.Context, fut velocity.ChildWorkflowFuture) error {
				return fut.Get(ctx, nil)
			},
		)
		return nil, err
	} else if patch := action.GetSetPatchMarker(); patch != nil {
		if ctx.GetVersion( patch.GetPatchId(), workflow.DefaultVersion, 1) == 1 {
			return ws.handleAction(ctx, patch.GetInnerAction())
		}
	} else if setWfState := action.GetSetWorkflowState(); setWfState != nil {
		ws.workflowState = setWfState
	} else if awaitState := action.GetAwaitWorkflowState(); awaitState != nil {
		err := ctx.Await( func() bool {
			if val, ok := ws.workflowState.Kvs[awaitState.Key]; ok {
				return val == awaitState.Value
			}
			return false
		})
		return nil, err
	} else if upsertMemo := action.GetUpsertMemo(); upsertMemo != nil {
		convertedMap := make(map[string]any, len(upsertMemo.GetUpsertedMemo().Fields))
		for k, v := range upsertMemo.GetUpsertedMemo().Fields {
			convertedMap[k] = v
		}
		err := ctx.UpsertMemo( convertedMap)
		return nil, err
	} else if upsertSA := action.GetUpsertSearchAttributes(); upsertSA != nil {
		convertedMap := make(map[string]any, len(upsertSA.GetSearchAttributes()))
		for k, v := range upsertSA.GetSearchAttributes() {
			convertedMap[k] = v
		}
		err := ctx.UpsertSearchAttributes( convertedMap)
		return nil, err
	} else if action.GetNestedActionSet() != nil {
		return ws.handleActionSet(ctx, action.GetNestedActionSet())
	} else if nexusOp := action.GetNexusOperation(); nexusOp != nil {
		return nil, handleNexusOperation(ctx, nexusOp, ws)
	} else if action.GetAwaitPendingActions() != nil {
		return nil, handleAwaitPendingActions(ctx, ws)
	} else if sig := action.GetSendSignal(); sig != nil {
		return nil, handleSendSignal(ctx, ws, sig)
	} else {
		return nil, fmt.Errorf("unrecognized action")
	}
	return nil, nil
}

func launchActivity(ctx workflow.Context, ws *KSWorkflowState, act *kitchensink.ExecuteActivityAction) error {
	actType, args := kitchensink.ActivityNameAndArgs(act)
	if act.GetIsLocal() != nil {
		opts := velocity.LocalActivityOptions{
			ScheduleToCloseTimeout: act.ScheduleToCloseTimeout.AsDuration(),
			StartToCloseTimeout:    act.StartToCloseTimeout.AsDuration(),
			RetryPolicy:            kitchensink.ConvertFromPBRetryPolicy(act.GetRetryPolicy()),
		}
		actCtx := ctx.WithLocalActivityOptions( opts)

		return withAwaitableChoice(actCtx, ws, func(ctx workflow.Context) velocity.Future {
			return ctx.ExecuteLocalActivity( actType, args...)
		}, act.GetAwaitableChoice())
	} else {
		waitForCancel := false
		if remote := act.GetRemote(); remote != nil {
			if remote.GetCancellationType() == kitchensink.ActivityCancellationType_WAIT_CANCELLATION_COMPLETED {
				waitForCancel = true
			}
		}

		var priority velocity.Priority
		if prio := act.GetPriority(); prio != nil {
			priority.PriorityKey = int(prio.PriorityKey)
		}
		if fk := act.GetFairnessKey(); fk != "" {
			return fmt.Errorf("fairness key is not supported yet")
		}
		if fw := act.GetFairnessWeight(); fw > 0 {
			return fmt.Errorf("fairness weight is not supported yet")
		}

		opts := velocity.ActivityOptions{
			TaskQueue:              act.TaskQueue,
			ScheduleToCloseTimeout: act.ScheduleToCloseTimeout.AsDuration(),
			StartToCloseTimeout:    act.StartToCloseTimeout.AsDuration(),
			ScheduleToStartTimeout: act.ScheduleToStartTimeout.AsDuration(),
			WaitForCancellation:    waitForCancel,
			HeartbeatTimeout:       act.HeartbeatTimeout.AsDuration(),
			RetryPolicy:            kitchensink.ConvertFromPBRetryPolicy(act.GetRetryPolicy()),
			Priority:               priority,
		}
		actCtx := ctx.WithActivityOptions( opts)
		return withAwaitableChoice(actCtx, ws, func(ctx workflow.Context) velocity.Future {
			return ctx.ExecuteActivity(actType, args...)
		}, act.GetAwaitableChoice())
	}
}

func withAwaitableChoice[F velocity.Future](
	ctx workflow.Context,
	ws *KSWorkflowState,
	starter func(workflow.Context) F,
	awaitChoice *kitchensink.AwaitableChoice,
) error {
	return withAwaitableChoiceCustom(ctx, ws, starter, awaitChoice,
		func(ctx workflow.Context, fut F) error {
			_ = ctx.Sleep( 1)
			return nil
		},
		func(ctx workflow.Context, fut F) error {
			return fut.Get(ctx, nil)
		})
}

func withAwaitableChoiceCustom[F velocity.Future](
	ctx workflow.Context,
	ws *KSWorkflowState,
	starter func(workflow.Context) F,
	awaitChoice *kitchensink.AwaitableChoice,
	afterStartedWaiter func(workflow.Context, F) error,
	afterCompletedWaiter func(workflow.Context, F) error,
) error {
	cancelCtx, cancel := ctx.WithCancel()
	fut := starter(cancelCtx)
	var err error
	didCancel := false
	if awaitChoice.GetAbandon() != nil {
		return nil
	} else if awaitChoice.GetCancelBeforeStarted() != nil {
		cancel()
		didCancel = true
		err = fut.Get(ctx, nil)
	} else if awaitChoice.GetCancelAfterStarted() != nil {
		err = afterStartedWaiter(ctx, fut)
		if err != nil {
			return err
		}
		cancel()
		didCancel = true
		err = fut.Get(ctx, nil)
	} else if awaitChoice.GetCancelAfterCompleted() != nil {
		res := afterCompletedWaiter(ctx, fut)
		cancel()
		err = res
	} else if awaitChoice.GetWaitStarted() != nil {
		err = afterStartedWaiter(ctx, fut)
		if err == nil && ws != nil {
			ws.pendingActions = append(ws.pendingActions, fut)
		}
	} else {
		err = fut.Get(ctx, nil)
	}

	// If we intentionally cancelled we want to swallow the cancel error to avoid bombing out the
	// whole workflow
	var canceledErr *velocity.CanceledError
	if didCancel && errors.As(err, &canceledErr) {
		err = nil
	}
	return err
}

func handleNexusOperation(ctx workflow.Context, nexusOp *kitchensink.ExecuteNexusOperation, state *KSWorkflowState) error {
	return withAwaitableChoiceCustom(ctx, state, func(ctx workflow.Context) velocity.RelayOperationFuture {
		client := ctx.NewRelayClient(nexusOp.Endpoint, KitchenSinkServiceName)
		nexusOptions := velocity.RelayOperationOptions{}
		input := &kitchensink.NexusHandlerInput{
			Input:                           nexusOp.Input,
			BeforeActions:                   nexusOp.BeforeActions,
			HandlerWorkflowId:               nexusOp.HandlerWorkflowId,
			HandlerWorkflowIdConflictPolicy: nexusOp.HandlerWorkflowIdConflictPolicy,
			WaitForSignal:                   nexusOp.WaitForSignal,
		}
		return client.Execute(nexusOp.Operation, input, nexusOptions)
	}, nexusOp.AwaitableChoice,
		func(ctx workflow.Context, fut velocity.RelayOperationFuture) error {
			return fut.Get(ctx, nil)
		},
		func(ctx workflow.Context, fut velocity.RelayOperationFuture) error {
			if expOutput := nexusOp.GetExpectedOutput(); expOutput != "" {
				var result string
				if err := fut.Get(ctx, &result); err != nil {
					return err
				}
				if expOutput != result {
					return fmt.Errorf("expected output %q, got %q", expOutput, result)
				}
				return nil
			}
			return fut.Get(ctx, nil)
		})
}

func handleSendSignal(ctx workflow.Context, ws *KSWorkflowState, action *kitchensink.SendSignalAction) error {
	return withAwaitableChoiceCustom(ctx, ws, func(ctx workflow.Context) velocity.Future {
		fut, setter := ctx.NewFuture()
		err := ctx.SignalExternalWorkflow(action.WorkflowId, action.RunId, action.SignalName, nil)
		setter.Set(nil, err)
		return fut
	}, action.AwaitableChoice,
		func(ctx workflow.Context, fut velocity.Future) error {
			return fut.Get(ctx, nil)
		},
		func(ctx workflow.Context, fut velocity.Future) error {
			return fut.Get(ctx, nil)
		})
}

func handleAwaitPendingActions(ctx workflow.Context, ws *KSWorkflowState) error {
	pending := ws.pendingActions
	ws.pendingActions = nil
	for i, fut := range pending {
		if err := fut.Get(ctx, nil); err != nil {
			return fmt.Errorf("pending action %d failed: %w", i, err)
		}
	}
	return nil
}

// Noop is used as a no-op activity.
func Noop(_ context.Context) error {
	return nil
}

func Payload(_ context.Context, inputData []byte, bytesToReturn int32) ([]byte, error) {
	output := make([]byte, bytesToReturn)
	//goland:noinspection GoDeprecation -- This is fine. We don't need crypto security.
	rand.Read(output)
	return output, nil
}

// Delay runs for the provided delay period.
func Delay(_ context.Context, delayFor time.Duration) error {
	time.Sleep(delayFor)
	return nil
}

// RetryableError throws retryable errors for N attempts, then succeeds
func RetryableError(ctx context.Context, config *kitchensink.ExecuteActivityAction_RetryableErrorActivity) error {
	info := activity.GetInfo(ctx)
	if info.Attempt <= config.FailAttempts {
		return velocity.NewApplicationError("retryable error", "RetryableError", nil)
	}
	return nil
}

// Timeout runs too long for N attempts (causing timeout), then completes quickly
func Timeout(ctx context.Context, config *kitchensink.ExecuteActivityAction_TimeoutActivity) error {
	info := activity.GetInfo(ctx)

	if info.Attempt <= config.FailAttempts {
		// Run until context is canceled (via StartToCloseTimeout)
		<-ctx.Done()
		return ctx.Err()
	}

	select {
	// Success case: run for configured duration
	case <-time.After(config.SuccessDuration.AsDuration()):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Heartbeat skips heartbeats for N attempts (causing heartbeat timeout), then sends them
func Heartbeat(ctx context.Context, config *kitchensink.ExecuteActivityAction_HeartbeatTimeoutActivity) error {
	info := activity.GetInfo(ctx)
	shouldSendHeartbeats := info.Attempt > config.FailAttempts
	// If we should not send heartbeats, run the activity until it is cancelled via heartbeat timeout.
	if !shouldSendHeartbeats {
		<-ctx.Done()
		return ctx.Err()
	}
	// Otherwise, run it for the configured success duration and heartbeat.
	<-time.After(config.SuccessDuration.AsDuration())
	activity.RecordHeartbeat(ctx)
	return nil
}

type ReturnOrErr struct {
	retme *common.Payload
	err   error
}

func NexusHandlerWorkflow(ctx workflow.Context, input *kitchensink.NexusHandlerInput) (string, error) {
	state := KSWorkflowState{
		workflowState: &kitchensink.WorkflowState{},
	}
	for _, actionSet := range input.BeforeActions {
		if _, err := state.handleActionSet(ctx, actionSet); err != nil {
			return "", err
		}
	}
	if input.WaitForSignal {
		ctx.GetSignalChannel("unblock").Receive(ctx, nil)
	}
	return input.Input, nil
}

// EchoSyncOperation returns the input synchronously without starting a workflow.
var EchoSyncOperation = nexus.NewSyncOperation("echo-sync", func(ctx context.Context, input *kitchensink.NexusHandlerInput, opts nexus.StartOperationOptions) (string, error) {
	if len(input.BeforeActions) > 0 {
		return "", nexus.HandlerErrorf(nexus.HandlerErrorTypeBadRequest, "before_actions not supported in echo-sync")
	}
	return input.Input, nil
})

// EchoAsyncOperation starts a NexusHandlerWorkflow that runs before_actions and returns the input.
var EchoAsyncOperation = relay.NewWorkflowRunOperation("echo-async", NexusHandlerWorkflow, func(ctx context.Context, input *kitchensink.NexusHandlerInput, opts nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
	if input.HandlerWorkflowId != "" {
		return client.StartWorkflowOptions{
			ID:                       input.HandlerWorkflowId,
			WorkflowIDConflictPolicy: input.HandlerWorkflowIdConflictPolicy,
			WorkflowExecutionTimeout: 60 * time.Minute,
		}, nil
	}
	return client.StartWorkflowOptions{
		ID: opts.RequestID,
	}, nil
})
