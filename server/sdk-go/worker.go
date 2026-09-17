package velocity

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/autoapply"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// ─── Active Workflow Registry (for signal/query/update delivery) ─────────────
// When workflows run asynchronously, they need to receive signals, queries, and
// updates from the server (forwarded from client activities). This registry maps
// workflow IDs to their running contexts.

var (
	activeWorkflows   = make(map[string]*workflowContextImpl)
	activeWorkflowsMu sync.RWMutex
)

// ActiveWorkflowCount returns the number of running workflows (for stats).
func ActiveWorkflowCount() int {
	activeWorkflowsMu.RLock()
	defer activeWorkflowsMu.RUnlock()
	return len(activeWorkflows)
}

// WorkerOptions contains options for creating a Worker.
type WorkerOptions struct {
	HostPort   string
	Namespace  string
	TaskQueue  string
	BuildID    string
	Workflows  map[string]WorkflowFunction
	Activities map[string]ActivityFunction
}

// workerNode is the internal worker implementation.
// The public Worker type is an interface defined in worker_compat.go.
type workerNode struct {
	conn       *Connection
	namespace  string
	taskQueue  string
	buildID    string
	identity   string
	running    bool
	stopCh     chan struct{}
	wg         sync.WaitGroup
	mu         sync.RWMutex

	// Stats
	workflowsStarted   int64
	workflowsCompleted int64
	workflowsFailed    int64
	activitiesStarted  int64
	activitiesCompleted int64
	activitiesFailed   int64
	tasksPolled        int64

	// Active workflow executions
	executions map[string]*workflowExecution
	execMu     sync.RWMutex

	// Activity execution tracking
	activityResults map[string]chan activityResult
	activityMu      sync.Mutex

	// Internal HTTP server for signal/query/update delivery
	internalPort   int
	internalServer *http.Server
}

type workflowExecution struct {
	workflowID string
	runID      string
	cancelFn   context.CancelFunc
	doneCh     chan struct{}
	result     interface{}
	err        error
}

type activityResult struct {
	value interface{}
	err   error
}

// NewWorker creates a new Worker.
func NewWorker(options WorkerOptions) (*workerNode, error) {
	if options.HostPort == "" {
		options.HostPort = "localhost:5000"
	}
	if options.Namespace == "" {
		options.Namespace = "default"
	}
	if options.TaskQueue == "" {
		return nil, fmt.Errorf("task queue is required")
	}
	if options.BuildID == "" {
		options.BuildID = "1.0"
	}

	conn, err := NewConnection(options.HostPort, false)
	if err != nil {
		return nil, fmt.Errorf("failed to create connection: %w", err)
	}

	hostname, _ := os.Hostname()
	identity := fmt.Sprintf("go-worker-%s@%s", options.BuildID, hostname)

	// Register workflows and activities from options
	for name, fn := range options.Workflows {
		RegisterWorkflow(name, fn)
	}
	for name, fn := range options.Activities {
		RegisterActivity(name, fn)
	}

	// Also merge autoapply registry entries
	autoWorkflows := autoapply.GetRegisteredWorkflows()
	for name, factory := range autoWorkflows {
		handler := factory()
		// Wrap the autoapply handler as a WorkflowFunction
		_ = handler
		// The autoapply registry is available via GetWorkflow() fallback
		_ = name
	}

	return &workerNode{
		conn:            conn,
		namespace:       options.Namespace,
		taskQueue:       options.TaskQueue,
		buildID:         options.BuildID,
		identity:        identity,
		stopCh:          make(chan struct{}),
		executions:      make(map[string]*workflowExecution),
		activityResults: make(map[string]chan activityResult),
	}, nil
}

// Run starts the worker and blocks until it's stopped.
func (w *workerNode) Run() error {
	if w.running {
		return fmt.Errorf("worker is already running")
	}

	w.running = true
	log.Printf("Worker started for task queue: %s", w.taskQueue)

	// Start internal HTTP server for signal/query/update delivery
	w.startInternalServer()

	// Start polling for workflow tasks
	w.wg.Add(1)
	go w.pollWorkflowTasks()

	// Start polling for activity tasks
	w.wg.Add(1)
	go w.pollActivityTasks()

	// Wait for stop signal
	<-w.stopCh

	// Wait for goroutines to finish
	w.wg.Wait()

	// Shutdown internal server
	if w.internalServer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		w.internalServer.Shutdown(ctx)
		cancel()
	}

	w.conn.Close()
	log.Println("Worker stopped")

	return nil
}

// startInternalServer starts an HTTP server on a dynamic port for receiving
// signal/query/update deliveries from the bench-server.
func (w *workerNode) startInternalServer() {
	mux := http.NewServeMux()

	// Signal delivery endpoint
	mux.HandleFunc("/internal/signal", func(rw http.ResponseWriter, r *http.Request) {
		var req struct {
			WorkflowID string      `json:"workflowId"`
			SignalName string      `json:"signalName"`
			Input      interface{} `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(rw, err.Error(), 400)
			return
		}
		activeWorkflowsMu.RLock()
		wfCtx, ok := activeWorkflows[req.WorkflowID]
		activeWorkflowsMu.RUnlock()
		if !ok {
			http.Error(rw, "workflow not found", 404)
			return
		}
		ch := wfCtx.GetSignalChannel(req.SignalName)
		ch.Send(wfCtx, req.Input)
		rw.WriteHeader(200)
		rw.Write([]byte(`{"ok":true}`))
	})

	// Query delivery endpoint
	mux.HandleFunc("/internal/query", func(rw http.ResponseWriter, r *http.Request) {
		var req struct {
			WorkflowID string `json:"workflowId"`
			QueryType  string `json:"queryType"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(rw, err.Error(), 400)
			return
		}
		activeWorkflowsMu.RLock()
		wfCtx, ok := activeWorkflows[req.WorkflowID]
		activeWorkflowsMu.RUnlock()
		if !ok {
			http.Error(rw, "workflow not found", 404)
			return
		}
		if handler, qok := wfCtx.queryHandlers[req.QueryType]; qok {
			// Call the query handler
			result, err := callQueryHandler(handler)
			if err != nil {
				json.NewEncoder(rw).Encode(map[string]interface{}{"error": err.Error()})
				return
			}
			json.NewEncoder(rw).Encode(map[string]interface{}{"result": result})
			return
		}
		http.Error(rw, "query handler not found", 404)
	})

	// Update delivery endpoint
	mux.HandleFunc("/internal/update", func(rw http.ResponseWriter, r *http.Request) {
		var req struct {
			WorkflowID string      `json:"workflowId"`
			UpdateName string      `json:"updateName"`
			Args       interface{} `json:"args"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			log.Printf("[DEBUG] /internal/update: decode error: %v", err)
			http.Error(rw, err.Error(), 400)
			return
		}
		log.Printf("[DEBUG] /internal/update: workflowId=%s, updateName=%s", req.WorkflowID, req.UpdateName)
		activeWorkflowsMu.RLock()
		wfCtx, ok := activeWorkflows[req.WorkflowID]
		activeWorkflowsMu.RUnlock()
		if !ok {
			log.Printf("[DEBUG] /internal/update: workflow %s not found in activeWorkflows", req.WorkflowID)
			http.Error(rw, "workflow not found", 404)
			return
		}
		log.Printf("[DEBUG] /internal/update: workflow %s found, checking update handler %s", req.WorkflowID, req.UpdateName)
		if handler, uok := wfCtx.updateHandlers[req.UpdateName]; uok {
			log.Printf("[DEBUG] /internal/update: calling update handler for %s", req.UpdateName)
			result, err := callUpdateHandler(handler, wfCtx, req.Args)
			if err != nil {
				log.Printf("[DEBUG] /internal/update: update handler error: %v", err)
				json.NewEncoder(rw).Encode(map[string]interface{}{"error": err.Error()})
				return
			}
			log.Printf("[DEBUG] /internal/update: update handler success")
			json.NewEncoder(rw).Encode(map[string]interface{}{"result": result})
			return
		}
		log.Printf("[DEBUG] /internal/update: update handler %s not found for workflow %s", req.UpdateName, req.WorkflowID)
		http.Error(rw, "update handler not found", 404)
	})

	// Health check
	mux.HandleFunc("/internal/health", func(rw http.ResponseWriter, r *http.Request) {
		rw.WriteHeader(200)
		rw.Write([]byte(`{"status":"ok"}`))
	})

	// Bind to a dynamic port
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Printf("Failed to start internal server: %v", err)
		return
	}

	w.internalPort = listener.Addr().(*net.TCPAddr).Port
	w.internalServer = &http.Server{Handler: mux}

	go func() {
		if err := w.internalServer.Serve(listener); err != nil && err != http.ErrServerClosed {
			log.Printf("Internal server error: %v", err)
		}
	}()

	log.Printf("Internal signal/query/update server on port %d", w.internalPort)
}

// InternalPort returns the port of the internal HTTP server.
func (w *workerNode) InternalPort() int {
	return w.internalPort
}

// Stop stops the worker.
func (w *workerNode) Stop() {
	if !w.running {
		return
	}

	log.Println("Worker stopping...")
	close(w.stopCh)
	w.running = false
}

// IsRunning returns true if the worker is running.
func (w *workerNode) IsRunning() bool {
	return w.running
}

// GetTaskQueue returns the task queue name.
func (w *workerNode) GetTaskQueue() string {
	return w.taskQueue
}

// ─── Workflow Execution ───────────────────────────────────────────────────────

// ExecuteWorkflow runs a workflow locally (for testing or embedded mode).
func (w *workerNode) ExecuteWorkflow(workflowID string, workflowType string, input interface{}) (interface{}, error) {
	fn, ok := GetWorkflow(workflowType)
	if !ok {
		return nil, fmt.Errorf("workflow %q not registered", workflowType)
	}

	_, cancel := context.WithCancel(context.Background())
	defer cancel()

	wfCtx := WorkflowContext{
		WorkflowID: workflowID,
		RunID:      fmt.Sprintf("run-%s-%d", workflowID, time.Now().UnixNano()),
		TaskQueue:  w.taskQueue,
		_worker:    w,
		_cancelFn:  cancel,
	}

	// Track the execution
	exec := &workflowExecution{
		workflowID: workflowID,
		runID:      wfCtx.RunID,
		cancelFn:   cancel,
		doneCh:     make(chan struct{}),
	}
	w.execMu.Lock()
	w.executions[workflowID] = exec
	w.execMu.Unlock()

	defer func() {
		w.execMu.Lock()
		delete(w.executions, workflowID)
		w.execMu.Unlock()
		close(exec.doneCh)
	}()

	// Execute the workflow function
	result, err := fn(wfCtx, input)
	exec.result = result
	exec.err = err

	if err != nil {
		return nil, err
	}
	return result, nil
}

// ─── In-Workflow Operations (called by workflow.go functions) ─────────────────

// executeActivity runs an activity locally on this worker.
func (w *workerNode) executeActivity(activityType string, input interface{}) (interface{}, error) {
	fn, ok := GetActivity(activityType)
	if !ok {
		return nil, fmt.Errorf("activity %q not registered", activityType)
	}

	actCtx := &ActivityContext{
		ActivityType: activityType,
		ActivityID:   fmt.Sprintf("act-%d", time.Now().UnixNano()),
		Attempt:      1,
	}

	return fn(actCtx, input)
}

// sleep pauses workflow execution for the given duration.
func (w *workerNode) sleep(workflowID string, duration time.Duration) error {
	select {
	case <-time.After(duration):
		return nil
	case <-w.stopCh:
		return fmt.Errorf("worker stopped during sleep")
	}
}

// executeChildWorkflow runs a child workflow on this worker.
// It supports both standard WorkflowFunction and autoapply-registered workflows.
func (w *workerNode) executeChildWorkflow(workflowType string, workflowID string, input interface{}) (interface{}, error) {
	// Try standard registry first
	_, ok := GetWorkflow(workflowType)
	if ok {
		childID := fmt.Sprintf("child-%s-%s", workflowID, workflowType)
		return w.ExecuteWorkflow(childID, workflowType, input)
	}

	// Try autoapply registry (for compat-registered workflows with arbitrary signatures)
	handler, err := autoapply.CreateWorkflow(workflowType)
	if err != nil {
		return nil, fmt.Errorf("child workflow %q not registered: %w", workflowType, err)
	}

	runID := fmt.Sprintf("run-%s-%d", workflowID, time.Now().UnixNano())
	wfCtxImpl := newWorkflowContextImpl(w, workflowID, runID, w.taskQueue)

	// Register in active workflows for signal/query/update delivery
	activeWorkflowsMu.Lock()
	activeWorkflows[workflowID] = wfCtxImpl
	activeWorkflowsMu.Unlock()

	doneCh := make(chan struct{})
	var result interface{}
	var execErr error

	go func() {
		defer func() {
			activeWorkflowsMu.Lock()
			delete(activeWorkflows, workflowID)
			activeWorkflowsMu.Unlock()
			close(doneCh)
		}()
		result, execErr = handler.Run(wfCtxImpl, json.RawMessage(mustMarshalJSON(input)))
	}()

	<-doneCh
	return result, execErr
}

// mustMarshalJSON marshals v to JSON, returning nil on error.
func mustMarshalJSON(v interface{}) []byte {
	if v == nil {
		return nil
	}
	data, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	return data
}

// ─── Task Polling ─────────────────────────────────────────────────────────────

// WorkflowTask represents a pending workflow task from the server.
type WorkflowTask struct {
	TaskToken    uint64          `json:"task_token"`
	WorkflowKey  uint64          `json:"workflow_key"`
	WorkflowType string          `json:"workflow_type"`
	WorkflowID   string          `json:"workflow_id"`
	StepIndex    uint32          `json:"step_index"`
	Attempt      int32           `json:"attempt"`
	Input        json.RawMessage `json:"input"`
}

// ActivityTask represents a pending activity task from the server.
type ActivityTask struct {
	TaskToken    uint64          `json:"task_token"`
	WorkflowKey  uint64          `json:"workflow_key"`
	ActivityType string          `json:"activity_type"`
	Input        json.RawMessage `json:"input"`
	StepIndex    uint32          `json:"step_index"`
	Attempt      int32           `json:"attempt"`
}

// pollWorkflowTasks polls for workflow tasks from the server.
func (w *workerNode) pollWorkflowTasks() {
	defer w.wg.Done()

	for {
		select {
		case <-w.stopCh:
			return
		default:
			atomic.AddInt64(&w.tasksPolled, 1)

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			task, err := w.conn.PollWorkflowTask(ctx, w.namespace, w.taskQueue, w.internalPort)
			cancel()

			if err != nil {
				log.Printf("Error polling workflow tasks: %v", err)
				time.Sleep(1 * time.Second)
				continue
			}

			if task == nil {
				time.Sleep(100 * time.Millisecond)
				continue
			}

			w.executeWorkflowTask(task)
		}
	}
}

// executeWorkflowTask dispatches a workflow task to the registered handler.
// The workflow runs ASYNCHRONOUSLY in a goroutine so it can wait for signals
// while the worker continues polling for more tasks.
func (w *workerNode) executeWorkflowTask(task *WorkflowTask) {
	// Create a workflow context bound to this worker
	runID := fmt.Sprintf("run-%s-%d", task.WorkflowID, time.Now().UnixNano())
	wfCtxImpl := newWorkflowContextImpl(w, task.WorkflowID, runID, w.taskQueue)

	// Register in active workflows for signal/query/update delivery
	activeWorkflowsMu.Lock()
	activeWorkflows[task.WorkflowID] = wfCtxImpl
	activeWorkflowsMu.Unlock()

	// Run the workflow asynchronously
	go func() {
		defer func() {
			activeWorkflowsMu.Lock()
			delete(activeWorkflows, task.WorkflowID)
			activeWorkflowsMu.Unlock()
		}()

		// Try standard WorkflowFunction registry first
		fn, ok := GetWorkflow(task.WorkflowType)
		if ok {
			atomic.AddInt64(&w.workflowsStarted, 1)
			var input interface{}
			if len(task.Input) > 0 {
				json.Unmarshal(task.Input, &input)
			}
			wfCtx := WorkflowContext{
				WorkflowID: task.WorkflowID,
				RunID:      runID,
				TaskQueue:  w.taskQueue,
				_worker:    w,
			}
			result, err := fn(wfCtx, input)
			w.handleWorkflowResult(task, result, err)
			return
		}

		// Try autoapply registry (includes wrappedWorkflowHandler)
		handler, err := autoapply.CreateWorkflow(task.WorkflowType)
		if err != nil {
			log.Printf("No workflow registered for type: %s", task.WorkflowType)
			commands := []map[string]interface{}{
				{"fail_workflow": map[string]interface{}{
					"reason": fmt.Sprintf("no workflow registered for type: %s", task.WorkflowType),
				}},
			}
			w.conn.RespondWorkflowTaskCompleted(context.Background(), task.TaskToken, commands, w.identity, w.namespace)
			return
		}

		atomic.AddInt64(&w.workflowsStarted, 1)
		log.Printf("[DEBUG] Executing workflow %s via autoapply handler %T", task.WorkflowType, handler)
		result, execErr := handler.Run(wfCtxImpl, task.Input)
		log.Printf("[DEBUG] Workflow %s completed: result=%v, err=%v", task.WorkflowType, result, execErr)
		w.handleWorkflowResult(task, result, execErr)
	}()
}

// handleWorkflowResult processes the result of a workflow execution,
// handling continue-as-new, completion, and failure.
func (w *workerNode) handleWorkflowResult(task *WorkflowTask, result interface{}, err error) {
	// Handle continue-as-new
	if canErr, ok := err.(*ContinueAsNewError); ok {
		newType := canErr.WorkflowType
		if newType == "" {
			newType = task.WorkflowType
		}
		log.Printf("[DEBUG] continue-as-new: Input type=%T", canErr.Input)
		// If the input is a Payload protobuf message, extract the data field
		// and re-wrap it as a Payload JSON so the worker can unwrap it.
		var newInput []byte
		if payload, isPayload := canErr.Input.(interface{ GetData() []byte }); isPayload {
			log.Printf("[DEBUG] continue-as-new: Payload matched, GetData() len=%d", len(payload.GetData()))
			// Wrap the binary data in a Payload JSON structure
			payloadJSON := map[string]interface{}{
				"metadata": map[string]interface{}{
					"encoding": "json/protobuf",
				},
				"data": base64.StdEncoding.EncodeToString(payload.GetData()),
			}
			newInput, _ = json.Marshal(payloadJSON)
		} else {
			log.Printf("[DEBUG] continue-as-new: Payload did NOT match, falling back to json.Marshal")
			newInput, _ = json.Marshal(canErr.Input)
		}
		log.Printf("[DEBUG] continue-as-new: newInput (first 300 chars): %s", string(newInput[:min(300, len(newInput))]))

		// Send continue_as_new command
		commands := []map[string]interface{}{
			{"continue_as_new": map[string]interface{}{
				"workflow_type": newType,
				"input":         json.RawMessage(newInput),
				"task_queue":    w.taskQueue,
			}},
		}
		w.conn.RespondWorkflowTaskCompleted(context.Background(), task.TaskToken, commands, w.identity, w.namespace)
		return
	}

	w.reportWorkflowResult(task.TaskToken, result, err)
}

// reportWorkflowResult sends the completion/failure response to the server.
func (w *workerNode) reportWorkflowResult(taskToken uint64, result interface{}, err error) {
	var commands []map[string]interface{}
	if err != nil {
		atomic.AddInt64(&w.workflowsFailed, 1)
		commands = []map[string]interface{}{
			{"fail_workflow": map[string]interface{}{"reason": err.Error()}},
		}
	} else {
		atomic.AddInt64(&w.workflowsCompleted, 1)
		resultBytes, _ := json.Marshal(result)
		commands = []map[string]interface{}{
			{"complete_workflow": map[string]interface{}{"result": resultBytes}},
		}
	}
	w.conn.RespondWorkflowTaskCompleted(context.Background(), taskToken, commands, w.identity, w.namespace)
}

// pollActivityTasks polls for activity tasks from the server.
func (w *workerNode) pollActivityTasks() {
	defer w.wg.Done()

	for {
		select {
		case <-w.stopCh:
			return
		default:
			atomic.AddInt64(&w.tasksPolled, 1)

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			task, err := w.conn.PollActivityTask(ctx, w.namespace, w.taskQueue)
			cancel()

			if err != nil {
				log.Printf("Error polling activity tasks: %v", err)
				time.Sleep(1 * time.Second)
				continue
			}

			if task == nil {
				time.Sleep(100 * time.Millisecond)
				continue
			}

			w.executeActivityTaskFromServer(task)
		}
	}
}

// executeActivityTaskFromServer dispatches an activity task to the registered handler.
func (w *workerNode) executeActivityTaskFromServer(task *ActivityTask) {
	fn, ok := GetActivity(task.ActivityType)
	if !ok {
		handler, err := autoapply.GetActivity(task.ActivityType)
		if err != nil {
			log.Printf("No activity registered for type: %s", task.ActivityType)
			w.conn.RespondActivityTaskFailed(
				context.Background(), task.TaskToken,
				fmt.Sprintf("no activity registered for type: %s", task.ActivityType),
				w.identity, w.namespace,
			)
			return
		}
		atomic.AddInt64(&w.activitiesStarted, 1)
		actCtx := &ActivityContext{
			ActivityType: task.ActivityType,
			ActivityID:   fmt.Sprintf("act-%d", task.TaskToken),
			Attempt:      task.Attempt,
		}
		result, execErr := handler(actCtx, task.Input)
		w.reportActivityResult(task.TaskToken, result, execErr)
		return
	}

	atomic.AddInt64(&w.activitiesStarted, 1)
	var input interface{}
	if len(task.Input) > 0 {
		json.Unmarshal(task.Input, &input)
	}

	actCtx := &ActivityContext{
		ActivityType: task.ActivityType,
		ActivityID:   fmt.Sprintf("act-%d", task.TaskToken),
		Attempt:      task.Attempt,
	}

	result, err := fn(actCtx, input)
	w.reportActivityResult(task.TaskToken, result, err)
}

// reportActivityResult sends the completion/failure response to the server.
func (w *workerNode) reportActivityResult(taskToken uint64, result interface{}, err error) {
	if err != nil {
		atomic.AddInt64(&w.activitiesFailed, 1)
		w.conn.RespondActivityTaskFailed(context.Background(), taskToken, err.Error(), w.identity, w.namespace)
		return
	}
	atomic.AddInt64(&w.activitiesCompleted, 1)
	resultBytes, _ := json.Marshal(result)
	w.conn.RespondActivityTaskCompleted(context.Background(), taskToken, string(resultBytes), w.identity, w.namespace)
}

// PollWorkflowTask polls the server for a workflow task (long-poll).
func (c *Connection) PollWorkflowTask(ctx context.Context, namespace, taskQueue string, workerPort int) (*WorkflowTask, error) {
	var result struct {
		Task *WorkflowTask `json:"task"`
	}
	body := map[string]interface{}{
		"namespace": namespace,
		"taskQueue": taskQueue,
	}
	if workerPort > 0 {
		body["workerPort"] = workerPort
	}
	err := c.doJSON(ctx, "POST", "/api/workers/poll-workflow", body, &result)
	if err != nil {
		return nil, err
	}
	return result.Task, nil
}

// RespondWorkflowTaskCompleted reports a workflow task as completed with commands.
func (c *Connection) RespondWorkflowTaskCompleted(ctx context.Context, taskToken uint64, commands []map[string]interface{}, identity, namespace string) error {
	return c.doJSON(ctx, "POST", "/api/workers/respond-workflow", map[string]interface{}{
		"taskToken": taskToken,
		"commands":  commands,
		"identity":  identity,
		"namespace": namespace,
	}, nil)
}

// PollActivityTask polls the server for an activity task (long-poll).
func (c *Connection) PollActivityTask(ctx context.Context, namespace, taskQueue string) (*ActivityTask, error) {
	var result struct {
		Task *ActivityTask `json:"task"`
	}
	err := c.doJSON(ctx, "POST", "/api/workers/poll-activity", map[string]interface{}{
		"namespace": namespace,
		"taskQueue": taskQueue,
	}, &result)
	if err != nil {
		return nil, err
	}
	return result.Task, nil
}

// RespondActivityTaskCompleted reports an activity task as completed.
func (c *Connection) RespondActivityTaskCompleted(ctx context.Context, taskToken uint64, result string, identity, namespace string) error {
	return c.doJSON(ctx, "POST", "/api/workers/respond-activity", map[string]interface{}{
		"taskToken": taskToken,
		"result":    result,
		"identity":  identity,
		"namespace": namespace,
	}, nil)
}

// RespondActivityTaskFailed reports an activity task as failed.
func (c *Connection) RespondActivityTaskFailed(ctx context.Context, taskToken uint64, failure string, identity, namespace string) error {
	return c.doJSON(ctx, "POST", "/api/workers/respond-activity-failed", map[string]interface{}{
		"taskToken": taskToken,
		"failure":   failure,
		"identity":  identity,
		"namespace": namespace,
	}, nil)
}

// ─── Query/Update Handler Helpers ─────────────────────────────────────────────

// callQueryHandler invokes a query handler using reflection.
func callQueryHandler(handler interface{}) (interface{}, error) {
	fnVal := reflect.ValueOf(handler)
	fnType := fnVal.Type()
	if fnType.Kind() != reflect.Func {
		return nil, fmt.Errorf("query handler is not a function")
	}
	// Query handlers typically take 0 or 1 args and return (result, error)
	var args []reflect.Value
	for i := 0; i < fnType.NumIn(); i++ {
		args = append(args, reflect.Zero(fnType.In(i)))
	}
	results := fnVal.Call(args)
	var result interface{}
	var err error
	if len(results) > 0 {
		result = results[0].Interface()
	}
	if len(results) > 1 {
		if e, ok := results[1].Interface().(error); ok {
			err = e
		}
	}
	return result, err
}

// callUpdateHandler invokes an update handler using reflection.
func callUpdateHandler(handler interface{}, wfCtx *workflowContextImpl, args interface{}) (interface{}, error) {
	fnVal := reflect.ValueOf(handler)
	fnType := fnVal.Type()
	if fnType.Kind() != reflect.Func {
		return nil, fmt.Errorf("update handler is not a function")
	}
	var callArgs []reflect.Value
	for i := 0; i < fnType.NumIn(); i++ {
		if i == 0 && fnType.In(0).Implements(reflect.TypeOf((*Context)(nil)).Elem()) {
			callArgs = append(callArgs, reflect.ValueOf(wfCtx))
		} else {
			// Unmarshal args to the expected type
			paramType := fnType.In(i)
			paramVal := reflect.New(paramType)
			if args != nil {
				// If the target is a protobuf message, use protojson for correct
				// oneof/WKT handling. The args may arrive as Go JSON (PascalCase keys)
				// or proto JSON (snake_case), so we try both formats.
				if msg, ok := paramVal.Interface().(proto.Message); ok {
					data, _ := json.Marshal(args)
					// Try protojson directly first (works if data uses proto field names)
					if err := protojson.Unmarshal(data, msg); err != nil {
						// Convert Go JSON (PascalCase) to proto JSON (snake_case) and retry
						var raw interface{}
						if json.Unmarshal(data, &raw) == nil {
							converted := ConvertGoJSONToProtoJSON(raw, msg)
							convertedBytes, cerr := json.Marshal(converted)
							if cerr == nil {
								if err2 := protojson.Unmarshal(convertedBytes, msg); err2 != nil {
									// Last resort: Go JSON (may fail for oneof)
									json.Unmarshal(data, paramVal.Interface())
								}
							}
						}
					}
				} else {
					data, _ := json.Marshal(args)
					json.Unmarshal(data, paramVal.Interface())
				}
			}
			callArgs = append(callArgs, paramVal.Elem())
		}
	}
	results := fnVal.Call(callArgs)
	var result interface{}
	var err error
	if len(results) > 0 {
		result = results[0].Interface()
	}
	if len(results) > 1 {
		if e, ok := results[1].Interface().(error); ok {
			err = e
		}
	}
	return result, err
}
