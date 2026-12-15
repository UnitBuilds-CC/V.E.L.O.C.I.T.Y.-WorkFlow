package velocity

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"reflect"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// workflowContextImpl implements the Context interface for workflow execution.
// It provides in-workflow primitives (activities, timers, signals, channels, etc.)
// needed by kitchen-sink and other complex workflows.
type workflowContextImpl struct {
	worker         *workerNode
	workflowID     string
	runID          string
	taskQueue      string
	doneCh         chan struct{}
	cancelCtx      context.Context
	cancelFn       context.CancelFunc
	activityOpts   *ActivityOptions
	localActOpts   *LocalActivityOptions
	childOpts      *ChildWorkflowOptions
	signals        map[string]*compatChannel
	signalsMu      *sync.Mutex
	logger         *compatLogger
	info           *WorkflowInfo
	execInfo       *WorkflowExecutionInfo
	queryHandlers  map[string]interface{}
	updateHandlers map[string]interface{}
}

// newWorkflowContextImpl creates a workflow context bound to a worker.
func newWorkflowContextImpl(w *workerNode, workflowID, runID, taskQueue string) *workflowContextImpl {
	ctx, cancel := context.WithCancel(context.Background())
	return &workflowContextImpl{
		worker:         w,
		workflowID:     workflowID,
		runID:          runID,
		taskQueue:      taskQueue,
		doneCh:         make(chan struct{}),
		cancelCtx:      ctx,
		cancelFn:       cancel,
		signals:        make(map[string]*compatChannel),
		signalsMu:      &sync.Mutex{},
		logger:         &compatLogger{workflowID: workflowID},
		info: &WorkflowInfo{
			WorkflowExecution: WorkflowExecution{WorkflowID: workflowID, RunID: runID},
			WorkflowType:      "",
			TaskQueue:         taskQueue,
			Namespace:         "default",
			Attempt:           1,
		},
		execInfo: &WorkflowExecutionInfo{
			WorkflowExecution:       WorkflowExecution{WorkflowID: workflowID, RunID: runID},
			TaskQueue:               taskQueue,
			Namespace:               "default",
			WorkflowExecutionTimeout: 10 * time.Minute,
			WorkflowRunTimeout:       10 * time.Minute,
			WorkflowTaskTimeout:      10 * time.Second,
			Attempt:                  1,
		},
		queryHandlers:  make(map[string]interface{}),
		updateHandlers: make(map[string]interface{}),
	}
}

// ─── Context Interface Implementation ──────────────────────────────────────────

func (c *workflowContextImpl) Done() <-chan struct{} {
	return c.cancelCtx.Done()
}

func (c *workflowContextImpl) Err() error {
	return c.cancelCtx.Err()
}

func (c *workflowContextImpl) Go(fn func(ctx Context)) {
	go func() {
		childCtx := &workflowContextImpl{
			worker:         c.worker,
			workflowID:     c.workflowID,
			runID:          c.runID,
			taskQueue:      c.taskQueue,
			doneCh:         c.doneCh,
			cancelCtx:      c.cancelCtx,
			cancelFn:       c.cancelFn,
			signals:        c.signals,
			signalsMu:      c.signalsMu,
			logger:         c.logger,
			info:           c.info,
			execInfo:       c.execInfo,
			queryHandlers:  c.queryHandlers,
			updateHandlers: c.updateHandlers,
		}
		fn(childCtx)
	}()
}

func (c *workflowContextImpl) Logger() Logger {
	return c.logger
}

func (c *workflowContextImpl) GetInfo() *WorkflowInfo {
	return c.info
}

func (c *workflowContextImpl) GetWorkflowInfo() *WorkflowExecutionInfo {
	return c.execInfo
}

func (c *workflowContextImpl) ExecuteActivity(activityType interface{}, args ...interface{}) Future {
	f, s := c.NewFuture()
	go func() {
		actType := fmt.Sprintf("%v", activityType)
		var input interface{}
		if len(args) == 1 {
			input = args[0]
		} else if len(args) > 1 {
			input = args
		}
		result, err := c.executeActivityLocal(actType, input)
		s.Set(result, err)
	}()
	return f
}

func (c *workflowContextImpl) ExecuteLocalActivity(activityType interface{}, args ...interface{}) Future {
	return c.ExecuteActivity(activityType, args...)
}

// executeActivityLocal runs an activity locally using the global raw activity
// registry (for compat-registered activities with arbitrary signatures) or the
// standard ActivityFunction registry.
func (c *workflowContextImpl) executeActivityLocal(activityType string, input interface{}) (interface{}, error) {
	// Check global raw activity registry first
	globalActivityRegistryMu.RLock()
	rawFn, rawOk := globalActivityRegistry[activityType]
	globalActivityRegistryMu.RUnlock()

	if rawOk {
		return callRawActivity(rawFn, activityType, input, c.workflowID, c.runID, c.taskQueue)
	}

	// Fall back to standard ActivityFunction registry
	fn, ok := GetActivity(activityType)
	if !ok {
		return nil, fmt.Errorf("activity %q not registered", activityType)
	}

	actCtx := &ActivityContext{
		ActivityType:      activityType,
		ActivityID:        fmt.Sprintf("act-%d", time.Now().UnixNano()),
		Attempt:           1,
		WorkflowExecution: WorkflowExecution{WorkflowID: c.workflowID, RunID: c.runID},
		WorkflowNamespace: "default",
		TaskQueue:         c.taskQueue,
	}
	return fn(actCtx, input)
}

// callRawActivity invokes a raw activity function using reflection to handle
// arbitrary signatures like func(context.Context, *T) (R, error).
func callRawActivity(rawFn interface{}, activityType string, input interface{}, wfID, runID, taskQueue string) (interface{}, error) {
	fnVal := reflect.ValueOf(rawFn)
	fnType := fnVal.Type()

	actCtx := &ActivityContext{
		ActivityType:      activityType,
		ActivityID:        fmt.Sprintf("act-%d", time.Now().UnixNano()),
		Attempt:           1,
		WorkflowExecution: WorkflowExecution{WorkflowID: wfID, RunID: runID},
		WorkflowNamespace: "default",
		TaskQueue:         taskQueue,
	}

	// Create a context.Context that carries the ActivityContext so that
	// activity.GetInfo(ctx) can retrieve workflow/activity metadata.
	actGoCtx := WithActivityContext(context.Background(), actCtx)

	var args []reflect.Value
	numIn := fnType.NumIn()

	if numIn == 0 {
		// func() (R, error)
	} else if numIn == 1 {
		// func(context.Context) or func(*ActivityContext)
		argType := fnType.In(0)
		if argType == reflect.TypeOf(actCtx) || argType == reflect.TypeOf((*ActivityContext)(nil)) {
			args = []reflect.Value{reflect.ValueOf(actCtx)}
		} else if argType.Implements(reflect.TypeOf((*context.Context)(nil)).Elem()) {
			args = []reflect.Value{reflect.ValueOf(actGoCtx)}
		} else {
			args = []reflect.Value{reflect.ValueOf(actGoCtx)}
		}
	} else {
		// func(context.Context, T1, T2, ...) or func(context.Context, *T)
		// First arg: context
		argType0 := fnType.In(0)
		if argType0.Implements(reflect.TypeOf((*context.Context)(nil)).Elem()) {
			args = append(args, reflect.ValueOf(actGoCtx))
		} else if argType0 == reflect.TypeOf(actCtx) || argType0 == reflect.TypeOf((*ActivityContext)(nil)) {
			args = append(args, reflect.ValueOf(actCtx))
		} else {
			args = append(args, reflect.ValueOf(actGoCtx))
		}
		// When ExecuteActivity is called with multiple args, they are bundled as
		// []interface{}{arg1, arg2, ...}. Unpack them so each element maps to the
		// corresponding function parameter.
		var inputArgs []interface{}
		if slice, ok := input.([]interface{}); ok {
			inputArgs = slice
		} else {
			inputArgs = []interface{}{input}
		}
		
		// Remaining args: convert input
		for i := 1; i < numIn; i++ {
			paramType := fnType.In(i)
			// Pick the corresponding input arg, or nil if we ran out.
			var singleInput interface{}
			if i-1 < len(inputArgs) {
				singleInput = inputArgs[i-1]
			}
			if singleInput == nil {
				args = append(args, reflect.Zero(paramType))
			} else {
				paramVal := reflect.New(paramType)
				data, _ := json.Marshal(singleInput)
				if err := json.Unmarshal(data, paramVal.Interface()); err != nil {
					// Try direct assignment
					inputVal := reflect.ValueOf(singleInput)
					if inputVal.Type().AssignableTo(paramType) {
						paramVal.Elem().Set(inputVal)
					} else if inputVal.Type().ConvertibleTo(paramType) {
						paramVal.Elem().Set(inputVal.Convert(paramType))
					}
				}
				args = append(args, paramVal.Elem())
			}
		}
	}

	results := fnVal.Call(args)

	var result interface{}
	var err error
	if len(results) > 0 {
		if results[0].IsValid() && !results[0].IsZero() {
			result = results[0].Interface()
		}
	}
	if len(results) > 1 {
		if e, ok := results[len(results)-1].Interface().(error); ok {
			err = e
		}
	}
	// Handle single error return
	if len(results) == 1 {
		if e, ok := results[0].Interface().(error); ok {
			return nil, e
		}
	}
	return result, err
}

func (c *workflowContextImpl) WithActivityOptions(opts ActivityOptions) Context {
	child := c.clone()
	child.activityOpts = &opts
	return child
}

func (c *workflowContextImpl) WithLocalActivityOptions(opts LocalActivityOptions) Context {
	child := c.clone()
	child.localActOpts = &opts
	return child
}

func (c *workflowContextImpl) WithChildOptions(opts ChildWorkflowOptions) Context {
	child := c.clone()
	child.childOpts = &opts
	return child
}

func (c *workflowContextImpl) ExecuteChildWorkflow(workflowType string, args ...interface{}) ChildWorkflowFuture {
	f, s := newCompatFuture()
	startF, startS := newCompatFuture()

	go func() {
		var input interface{}
		if len(args) == 1 {
			input = args[0]
		} else if len(args) > 1 {
			input = args
		}

		childID := fmt.Sprintf("child-%s-%s-%d", c.workflowID, workflowType, time.Now().UnixNano())
		if c.childOpts != nil && c.childOpts.WorkflowID != "" {
			childID = c.childOpts.WorkflowID
		}

		startS.Set(childID, nil)

		result, err := c.worker.executeChildWorkflow(workflowType, childID, input)
		s.Set(result, err)
	}()

	return &compatChildWorkflowFuture{future: f, startFuture: startF, ctx: c}
}

func (c *workflowContextImpl) Sleep(d time.Duration) error {
	if d <= 0 {
		return nil
	}
	select {
	case <-time.After(d):
		return nil
	case <-c.cancelCtx.Done():
		return &CanceledError{Message: "workflow cancelled during sleep"}
	}
}

func (c *workflowContextImpl) GetSignalChannel(name string) Channel {
	if c.signalsMu != nil {
		c.signalsMu.Lock()
		defer c.signalsMu.Unlock()
	}
	if ch, ok := c.signals[name]; ok {
		return ch
	}
	ch := newCompatChannel(name)
	c.signals[name] = ch
	return ch
}

func (c *workflowContextImpl) SetQueryHandler(queryType string, handler interface{}) error {
	c.queryHandlers[queryType] = handler
	return nil
}

func (c *workflowContextImpl) SetUpdateHandler(updateName string, handler interface{}) error {
	c.updateHandlers[updateName] = handler
	return nil
}

func (c *workflowContextImpl) NewChannel() Channel {
	return newCompatChannel("")
}

func (c *workflowContextImpl) NewFuture() (Future, FutureSetter) {
	return newCompatFuture()
}

func (c *workflowContextImpl) Await(condition func() bool) error {
	for {
		if condition() {
			return nil
		}
		select {
		case <-c.cancelCtx.Done():
			return &CanceledError{Message: "workflow cancelled during await"}
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (c *workflowContextImpl) AwaitWithTimeout(timeout time.Duration, condition func() bool) (bool, error) {
	deadline := time.After(timeout)
	for {
		if condition() {
			return true, nil
		}
		select {
		case <-deadline:
			return condition(), nil
		case <-c.cancelCtx.Done():
			return false, &CanceledError{Message: "workflow cancelled during await"}
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (c *workflowContextImpl) UpsertSearchAttributes(attributes interface{}) error {
	return nil // No-op for benchmark
}

func (c *workflowContextImpl) UpsertMemo(memo interface{}) error {
	return nil // No-op for benchmark
}

func (c *workflowContextImpl) GetVersion(changeID string, minSupported int, maxSupported int) int {
	return maxSupported
}

func (c *workflowContextImpl) SignalExternalWorkflow(workflowID, runID, signalName string, arg interface{}) error {
	if c.worker == nil || c.worker.conn == nil {
		return fmt.Errorf("no connection available for external signal")
	}
	return c.worker.conn.SignalWorkflow(context.Background(), &SignalWorkflowRequest{
		WorkflowID: workflowID,
		SignalName: signalName,
		Input:      []interface{}{arg},
	})
}

func (c *workflowContextImpl) WithCancel() (Context, context.CancelFunc) {
	child := c.clone()
	ctx, cancel := context.WithCancel(c.cancelCtx)
	child.cancelCtx = ctx
	child.cancelFn = cancel
	child.doneCh = make(chan struct{})
	return child, cancel
}

func (c *workflowContextImpl) RecordHeartbeat(details ...interface{}) {
	// No-op for benchmark
}

func (c *workflowContextImpl) NewRelayClient(endpoint, service string) *RelayClient {
	return &RelayClient{Endpoint: endpoint, Service: service}
}

// clone creates a shallow copy of the context for option-carrying child contexts.
func (c *workflowContextImpl) clone() *workflowContextImpl {
	child := *c
	return &child
}

// ─── Compat Channel ────────────────────────────────────────────────────────────

type compatChannel struct {
	name   string
	ch     chan interface{}
	closed bool
	mu     sync.Mutex
}

func newCompatChannel(name string) *compatChannel {
	return &compatChannel{
		name: name,
		ch:   make(chan interface{}, 100),
	}
}

func (ch *compatChannel) Send(ctx Context, v interface{}) {
	ch.mu.Lock()
	if ch.closed {
		ch.mu.Unlock()
		return
	}
	ch.mu.Unlock()
	select {
	case ch.ch <- v:
	case <-ctx.Done():
	}
}

func (ch *compatChannel) Receive(ctx Context, valuePtr interface{}) (more bool) {
	select {
	case v, ok := <-ch.ch:
		if !ok {
			return false
		}
		if valuePtr != nil {
			assignValue(v, valuePtr)
		}
		return true
	case <-ctx.Done():
		return false
	}
}

func (ch *compatChannel) ReceiveAsync(valuePtr interface{}) (ok bool) {
	select {
	case v, more := <-ch.ch:
		if !more {
			return false
		}
		if valuePtr != nil {
			assignValue(v, valuePtr)
		}
		return true
	default:
		return false
	}
}

func (ch *compatChannel) Close() {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	if !ch.closed {
		ch.closed = true
		close(ch.ch)
	}
}

// assignValue uses JSON round-trip to assign a value to a pointer, handling
// type mismatches between JSON-decoded values and expected Go types.
func assignValue(v interface{}, valuePtr interface{}) {
	if v == nil || valuePtr == nil {
		return
	}
	// If the target is a protobuf message, use protojson for correct oneof/WKT handling.
	// The source data may come in Go JSON format (PascalCase) or proto JSON (snake_case).
	if msg, ok := valuePtr.(proto.Message); ok {
		data, err := json.Marshal(v)
		if err != nil {
			return
		}
		// Try protojson directly first (works if data uses proto field names)
		if err := protojson.Unmarshal(data, msg); err == nil {
			return
		}
		// Try converting Go JSON (PascalCase) to proto JSON (snake_case)
		var raw interface{}
		if json.Unmarshal(data, &raw) == nil {
			converted := ConvertGoJSONToProtoJSON(raw, msg)
			if convertedBytes, cerr := json.Marshal(converted); cerr == nil {
				if protojson.Unmarshal(convertedBytes, msg) == nil {
					return
				}
			}
		}
		// Last resort: Go JSON (may fail for oneof fields)
		json.Unmarshal(data, valuePtr)
		return
	}
	data, err := json.Marshal(v)
	if err != nil {
		return
	}
	json.Unmarshal(data, valuePtr)
}

// ─── Compat Future ─────────────────────────────────────────────────────────────

type compatFuture struct {
	result interface{}
	err    error
	done   chan struct{}
}

func newCompatFuture() (*compatFuture, *compatFutureSetter) {
	f := &compatFuture{done: make(chan struct{})}
	return f, &compatFutureSetter{f: f}
}

func (f *compatFuture) Get(ctx Context, valuePtr interface{}) error {
	select {
	case <-f.done:
		if valuePtr != nil && f.result != nil {
			assignValue(f.result, valuePtr)
		}
		return f.err
	case <-ctx.Done():
		return &CanceledError{Message: "context cancelled waiting for future"}
	}
}

func (f *compatFuture) IsDone() bool {
	select {
	case <-f.done:
		return true
	default:
		return false
	}
}

type compatFutureSetter struct {
	f *compatFuture
}

func (s *compatFutureSetter) Set(value interface{}, err error) {
	s.f.result = value
	s.f.err = err
	select {
	case <-s.f.done:
	default:
		close(s.f.done)
	}
}

// ─── Compat ChildWorkflowFuture ────────────────────────────────────────────────

type compatChildWorkflowFuture struct {
	future      *compatFuture
	startFuture *compatFuture
	ctx         *workflowContextImpl
}

func (f *compatChildWorkflowFuture) Get(ctx Context, valuePtr interface{}) error {
	return f.future.Get(ctx, valuePtr)
}

func (f *compatChildWorkflowFuture) IsDone() bool {
	return f.future.IsDone()
}

func (f *compatChildWorkflowFuture) GetChildWorkflowExecution() Future {
	return f.startFuture
}

func (f *compatChildWorkflowFuture) SignalChildWorkflow(ctx Context, signalName string, data interface{}) error {
	return f.ctx.SignalExternalWorkflow("", "", signalName, data)
}
// ─── Compat Logger ─────────────────────────────────────────────────────────────

type compatLogger struct {
	workflowID string
}

func (l *compatLogger) Debug(msg string, keyvals ...interface{}) {
	log.Printf("[DEBUG] [%s] %s %v", l.workflowID, msg, keyvals)
}

func (l *compatLogger) Info(msg string, keyvals ...interface{}) {
	log.Printf("[INFO] [%s] %s %v", l.workflowID, msg, keyvals)
}

func (l *compatLogger) Warn(msg string, keyvals ...interface{}) {
	log.Printf("[WARN] [%s] %s %v", l.workflowID, msg, keyvals)
}

func (l *compatLogger) Error(msg string, keyvals ...interface{}) {
	log.Printf("[ERROR] [%s] %s %v", l.workflowID, msg, keyvals)
}
