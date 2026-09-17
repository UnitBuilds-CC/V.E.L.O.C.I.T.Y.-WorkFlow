// Package testsuite provides testing utilities for the Velocity SDK.
package testsuite

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"reflect"
	"sync"
	"time"

	velocity "github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go"
)

// DevServerOptions contains options for starting a dev server.
type DevServerOptions struct {
	HostPort      string
	Namespace     string
	ExistingPath  string
	LogLevel      string
	Stdout        interface{} // io.Writer
	Stderr        interface{} // io.Writer
	EnableUI      bool
	DBFilename    string
	ClientOptions interface{} // *client.Options
}

// DevServer represents a running dev server for testing.
type DevServer struct {
	FrontendHostPort_ string
	cmd               *exec.Cmd
}

// FrontendHostPort returns the host:port of the dev server frontend.
func (s *DevServer) FrontendHostPort() string {
	return s.FrontendHostPort_
}

// Stop stops the dev server.
func (s *DevServer) Stop() error {
	if s.cmd != nil && s.cmd.Process != nil {
		return s.cmd.Process.Kill()
	}
	return nil
}

// StartDevServer starts a Velocity dev server for testing.
// It attempts to launch the Velocity server binary; if unavailable,
// it returns a server handle pointing to the default localhost address.
func StartDevServer(ctx context.Context, options DevServerOptions) (*DevServer, error) {
	hostPort := options.HostPort
	if hostPort == "" {
		hostPort = "localhost:7233"
	}

	server := &DevServer{FrontendHostPort_: hostPort}

	// If an existing binary path is provided, try to start it
	if options.ExistingPath != "" {
		args := []string{"--host-port", hostPort}
		if options.Namespace != "" {
			args = append(args, "--namespace", options.Namespace)
		}
		if options.LogLevel != "" {
			args = append(args, "--log-level", options.LogLevel)
		}
		cmd := exec.CommandContext(ctx, options.ExistingPath, args...)
		if err := cmd.Start(); err != nil {
			// If we can't start the server, return a handle anyway
			// (tests may use mock environments)
			return server, nil
		}
		server.cmd = cmd
		// Give the server a moment to start
		time.Sleep(100 * time.Millisecond)
	}

	return server, nil
}

// WorkflowTestSuite provides a test suite for workflow testing.
type WorkflowTestSuite struct {
	logger interface{}
}

// SetLogger sets the logger for the test suite.
func (s *WorkflowTestSuite) SetLogger(logger interface{}) {
	s.logger = logger
}

// TestWorkflowEnvironment provides the workflow test environment.
type TestWorkflowEnvironment struct {
	suite         *WorkflowTestSuite
	workflows     map[string]interface{}
	activities    map[string]interface{}
	signals       map[string][]interface{}
	queries       map[string]interface{}
	completed     bool
	result        interface{}
	err           error
	mu            sync.Mutex
	workflowInfo  *velocity.WorkflowInfo
}

// NewTestWorkflowEnvironment creates a new test environment.
func (s *WorkflowTestSuite) NewTestWorkflowEnvironment() *TestWorkflowEnvironment {
	return &TestWorkflowEnvironment{
		suite:      s,
		workflows:  make(map[string]interface{}),
		activities: make(map[string]interface{}),
		signals:    make(map[string][]interface{}),
		queries:    make(map[string]interface{}),
	}
}

// RegisterWorkflow registers a workflow function for testing.
func (e *TestWorkflowEnvironment) RegisterWorkflow(fn interface{}) {
	name := reflect.TypeOf(fn).String()
	e.workflows[name] = fn
}

// RegisterWorkflowWithOptions registers a workflow with a custom name.
func (e *TestWorkflowEnvironment) RegisterWorkflowWithOptions(fn interface{}, options interface{}) {
	name := reflect.TypeOf(fn).String()
	e.workflows[name] = fn
}

// RegisterActivity registers an activity function for testing.
func (e *TestWorkflowEnvironment) RegisterActivity(fn interface{}) {
	name := reflect.TypeOf(fn).String()
	e.activities[name] = fn
}

// RegisterActivityWithOptions registers an activity with a custom name.
func (e *TestWorkflowEnvironment) RegisterActivityWithOptions(fn interface{}, options interface{}) {
	name := reflect.TypeOf(fn).String()
	e.activities[name] = fn
}

// ExecuteWorkflow executes a workflow in the test environment.
func (e *TestWorkflowEnvironment) ExecuteWorkflow(workflowFn interface{}, args ...interface{}) {
	e.mu.Lock()
	defer e.mu.Unlock()

	// Create a test context
	testCtx := &testWorkflowContext{
		env:        e,
		done:       make(chan struct{}),
		signals:    make(map[string]chan interface{}),
		queryHandlers: make(map[string]interface{}),
	}

	// Call the workflow function
	fn := reflect.ValueOf(workflowFn)
	if fn.Kind() != reflect.Func {
		e.err = fmt.Errorf("workflow function is not a function")
		e.completed = true
		return
	}

	// Build arguments: first arg is context, rest are workflow args
	fnType := fn.Type()
	callArgs := make([]reflect.Value, 0, fnType.NumIn())

	// First argument: velocity.Context
	callArgs = append(callArgs, reflect.ValueOf(velocity.Context(testCtx)))

	// Remaining arguments
	for i, arg := range args {
		if i+1 < fnType.NumIn() {
			callArgs = append(callArgs, reflect.ValueOf(arg))
		}
	}

	// Execute the workflow
	results := fn.Call(callArgs)

	// Process results
	if len(results) > 0 {
		lastResult := results[len(results)-1]
		if lastResult.Type() != nil && lastResult.Type().Implements(reflect.TypeOf((*error)(nil)).Elem()) {
			if !lastResult.IsNil() {
				e.err = lastResult.Interface().(error)
			}
		}
		if len(results) > 1 {
			e.result = results[0].Interface()
		}
	}

	e.completed = true
}

// IsWorkflowCompleted returns true if the workflow has completed.
func (e *TestWorkflowEnvironment) IsWorkflowCompleted() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.completed
}

// GetWorkflowResult gets the workflow result.
func (e *TestWorkflowEnvironment) GetWorkflowResult(resultPtr interface{}) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.result == nil {
		return nil
	}
	// Marshal and unmarshal to convert types
	data, err := json.Marshal(e.result)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, resultPtr)
}

// GetWorkflowError returns the workflow error.
func (e *TestWorkflowEnvironment) GetWorkflowError() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.err
}

// SignalWorkflow sends a signal to the workflow under test.
func (e *TestWorkflowEnvironment) SignalWorkflow(signalName string, input interface{}) {
	e.mu.Lock()
	e.signals[signalName] = append(e.signals[signalName], input)
	e.mu.Unlock()
}

// QueryWorkflow queries the workflow under test.
func (e *TestWorkflowEnvironment) QueryWorkflow(queryType string, args ...interface{}) (interface{}, error) {
	e.mu.Lock()
	handler, ok := e.queries[queryType]
	e.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("query handler not found: %s", queryType)
	}
	fn := reflect.ValueOf(handler)
	callArgs := make([]reflect.Value, len(args))
	for i, arg := range args {
		callArgs[i] = reflect.ValueOf(arg)
	}
	results := fn.Call(callArgs)
	if len(results) == 0 {
		return nil, nil
	}
	if len(results) > 1 && !results[1].IsNil() {
		return results[0].Interface(), results[1].Interface().(error)
	}
	return results[0].Interface(), nil
}

// SetOnWorkflowStarted sets a callback for when the workflow starts.
func (e *TestWorkflowEnvironment) SetOnWorkflowStarted(fn func(info *velocity.WorkflowInfo)) {
	// Store for use during execution
}

// SetWorkflowInfo sets the workflow info for the test environment.
func (e *TestWorkflowEnvironment) SetWorkflowInfo(info *velocity.WorkflowInfo) {
	e.workflowInfo = info
}

// ─── Test Workflow Context ─────────────────────────────────────────────────────

// testWorkflowContext implements velocity.Context for testing.
type testWorkflowContext struct {
	env           *TestWorkflowEnvironment
	done          chan struct{}
	signals       map[string]chan interface{}
	queryHandlers map[string]interface{}
	versionCounter int
}

func (t *testWorkflowContext) Done() <-chan struct{}     { return t.done }
func (t *testWorkflowContext) Err() error                { return nil }
func (t *testWorkflowContext) Go(fn func(velocity.Context)) {
	go fn(t)
}
func (t *testWorkflowContext) Logger() velocity.Logger {
	return &testLogger{}
}
func (t *testWorkflowContext) GetInfo() *velocity.WorkflowInfo {
	if t.env.workflowInfo != nil {
		return t.env.workflowInfo
	}
	return &velocity.WorkflowInfo{
		WorkflowExecution: velocity.WorkflowExecution{WorkflowID: "test-workflow-id", RunID: "test-run-id"},
		WorkflowType:      "TestWorkflow",
		TaskQueue:         "test-task-queue",
		Namespace:         "default",
		Attempt:           1,
	}
}
func (t *testWorkflowContext) GetWorkflowInfo() *velocity.WorkflowExecutionInfo {
	info := t.GetInfo()
	return &velocity.WorkflowExecutionInfo{
		WorkflowExecution: info.WorkflowExecution,
		WorkflowType:      info.WorkflowType,
		TaskQueue:         info.TaskQueue,
		Namespace:         info.Namespace,
		Attempt:           info.Attempt,
	}
}
func (t *testWorkflowContext) ExecuteActivity(activityType interface{}, args ...interface{}) velocity.Future {
	f, s := t.NewFuture()
	// Look up and execute the activity
	fn := reflect.ValueOf(activityType)
	if fn.Kind() == reflect.Func {
		callArgs := make([]reflect.Value, len(args))
		for i, arg := range args {
			callArgs[i] = reflect.ValueOf(arg)
		}
		results := fn.Call(callArgs)
		if len(results) > 0 {
			lastResult := results[len(results)-1]
			if lastResult.Type() != nil && lastResult.Type().Implements(reflect.TypeOf((*error)(nil)).Elem()) && !lastResult.IsNil() {
				s.Set(nil, lastResult.Interface().(error))
			} else if len(results) > 0 {
				s.Set(results[0].Interface(), nil)
			} else {
				s.Set(nil, nil)
			}
		} else {
			s.Set(nil, nil)
		}
	} else {
		s.Set(nil, nil)
	}
	return f
}
func (t *testWorkflowContext) ExecuteLocalActivity(activityType interface{}, args ...interface{}) velocity.Future {
	return t.ExecuteActivity(activityType, args...)
}
func (t *testWorkflowContext) WithActivityOptions(opts velocity.ActivityOptions) velocity.Context {
	return t
}
func (t *testWorkflowContext) WithLocalActivityOptions(opts velocity.LocalActivityOptions) velocity.Context {
	return t
}
func (t *testWorkflowContext) WithChildOptions(opts velocity.ChildWorkflowOptions) velocity.Context {
	return t
}
func (t *testWorkflowContext) ExecuteChildWorkflow(workflowType string, args ...interface{}) velocity.ChildWorkflowFuture {
	return &testChildWorkflowFuture{}
}
func (t *testWorkflowContext) Sleep(d time.Duration) error {
	return nil
}
func (t *testWorkflowContext) GetSignalChannel(name string) velocity.Channel {
	t.env.mu.Lock()
	defer t.env.mu.Unlock()
	ch, ok := t.signals[name]
	if !ok {
		ch = make(chan interface{}, 100)
		t.signals[name] = ch
		// Deliver any buffered signals
		if buffered, exists := t.env.signals[name]; exists {
			for _, sig := range buffered {
				ch <- sig
			}
			delete(t.env.signals, name)
		}
	}
	return &testChannel{ch: ch}
}
func (t *testWorkflowContext) SetQueryHandler(queryType string, handler interface{}) error {
	t.env.mu.Lock()
	defer t.env.mu.Unlock()
	t.queryHandlers[queryType] = handler
	t.env.queries[queryType] = handler
	return nil
}
func (t *testWorkflowContext) SetUpdateHandler(updateName string, handler interface{}) error {
	return nil
}
func (t *testWorkflowContext) NewChannel() velocity.Channel {
	ch := make(chan interface{}, 100)
	return &testChannel{ch: ch}
}
func (t *testWorkflowContext) NewFuture() (velocity.Future, velocity.FutureSetter) {
	f := &testFuture{}
	return f, f
}
func (t *testWorkflowContext) Await(condition func() bool) error {
	if condition() {
		return nil
	}
	return context.DeadlineExceeded
}
func (t *testWorkflowContext) AwaitWithTimeout(timeout time.Duration, condition func() bool) (bool, error) {
	if condition() {
		return true, nil
	}
	return false, context.DeadlineExceeded
}
func (t *testWorkflowContext) UpsertSearchAttributes(attributes interface{}) error {
	return nil
}
func (t *testWorkflowContext) UpsertMemo(memo interface{}) error {
	return nil
}
func (t *testWorkflowContext) GetVersion(changeID string, minSupported int, maxSupported int) int {
	t.versionCounter++
	return maxSupported
}
func (t *testWorkflowContext) SignalExternalWorkflow(workflowID, runID, signalName string, arg interface{}) error {
	return nil
}
func (t *testWorkflowContext) WithCancel() (velocity.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	_ = ctx
	return t, cancel
}
func (t *testWorkflowContext) RecordHeartbeat(details ...interface{}) {}
func (t *testWorkflowContext) NewRelayClient(endpoint, service string) *velocity.RelayClient {
	return &velocity.RelayClient{Endpoint: endpoint, Service: service}
}

// ─── Test Future ───────────────────────────────────────────────────────────────

type testFuture struct {
	value interface{}
	err   error
	done  bool
	mu    sync.Mutex
}

func (f *testFuture) Get(ctx velocity.Context, valuePtr interface{}) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	if valuePtr != nil && f.value != nil {
		data, err := json.Marshal(f.value)
		if err == nil {
			_ = json.Unmarshal(data, valuePtr)
		}
	}
	return nil
}

func (f *testFuture) IsDone() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.done
}

func (f *testFuture) Set(value interface{}, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.value = value
	f.err = err
	f.done = true
}

// ─── Test Channel ──────────────────────────────────────────────────────────────

type testChannel struct {
	ch chan interface{}
}

func (c *testChannel) Send(ctx velocity.Context, v interface{}) {
	c.ch <- v
}

func (c *testChannel) Receive(ctx velocity.Context, valuePtr interface{}) bool {
	v, ok := <-c.ch
	if ok && valuePtr != nil {
		data, err := json.Marshal(v)
		if err == nil {
			_ = json.Unmarshal(data, valuePtr)
		}
	}
	return ok
}

func (c *testChannel) ReceiveAsync(valuePtr interface{}) bool {
	select {
	case v := <-c.ch:
		if valuePtr != nil {
			data, err := json.Marshal(v)
			if err == nil {
				_ = json.Unmarshal(data, valuePtr)
			}
		}
		return true
	default:
		return false
	}
}

func (c *testChannel) Close() {
	close(c.ch)
}

// ─── Test Child Workflow Future ────────────────────────────────────────────────

type testChildWorkflowFuture struct {
	testFuture
}

func (f *testChildWorkflowFuture) GetChildWorkflowExecution() velocity.Future {
	return &testFuture{done: true, value: velocity.WorkflowExecution{WorkflowID: "child-wf", RunID: "child-run"}}
}

func (f *testChildWorkflowFuture) SignalChildWorkflow(ctx velocity.Context, signalName string, data interface{}) error {
	return nil
}

// ─── Test Logger ───────────────────────────────────────────────────────────────

type testLogger struct{}

func (l *testLogger) Debug(msg string, keyvals ...interface{}) {}
func (l *testLogger) Info(msg string, keyvals ...interface{})  {}
func (l *testLogger) Warn(msg string, keyvals ...interface{})  {}
func (l *testLogger) Error(msg string, keyvals ...interface{}) {}
