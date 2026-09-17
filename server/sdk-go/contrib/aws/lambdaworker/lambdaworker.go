// Package lambdaworker provides AWS Lambda worker support for the Velocity SDK.
// It enables workflow activities to be executed as Lambda function invocations,
// providing serverless compute scaling for activity execution.
package lambdaworker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	velocity "github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go"
	"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/client"
)

// Options contains configuration for the Lambda worker.
type Options struct {
	// Namespace is the Velocity namespace this worker serves.
	Namespace string
	// TaskQueues lists the task queues this worker polls.
	TaskQueues []string
	// Identity is the worker identity for tracking.
	Identity string
	// MaxConcurrent limits concurrent activity executions.
	MaxConcurrent int
	// LambdaEndpoint is the AWS Lambda invocation endpoint.
	LambdaEndpoint string
	// LambdaRegion is the AWS region for Lambda.
	LambdaRegion string
	// FunctionName is the Lambda function name to invoke.
	FunctionName string
	// PollInterval is how often to poll for new tasks.
	PollInterval time.Duration
	// Client is the Velocity client to use.
	Client *velocity.Client

	// ─── Temporal Compatibility Fields ──────────────────────────────────────
	// TaskQueue is the primary task queue (Temporal compat).
	TaskQueue string
	// ClientOptions holds client configuration (Temporal compat).
	ClientOptions client.Options
	// WorkerOptions holds worker configuration (Temporal compat).
	WorkerOptions velocity.Options

	// registration accumulators for Temporal-compat Register* methods
	workflowRegistrations   []workflowReg
	activityRegistrations   []activityReg
	nexusServiceRegistrations []interface{}
}

type workflowReg struct {
	wf      interface{}
	options *velocity.RegisterWorkflowOptions
}

type activityReg struct {
	act     interface{}
	options *velocity.RegisterActivityOptions
}

// Worker represents a running Lambda worker.
type Worker struct {
	opts   Options
	client *velocity.Client
	done   chan struct{}
}

// ─── Temporal Compatibility Registration Methods ────────────────────────────────

// RegisterWorkflow registers a workflow function.
func (o *Options) RegisterWorkflow(wf interface{}) {
	o.workflowRegistrations = append(o.workflowRegistrations, workflowReg{wf: wf})
}

// RegisterWorkflowWithOptions registers a workflow function with options.
func (o *Options) RegisterWorkflowWithOptions(wf interface{}, opts velocity.RegisterWorkflowOptions) {
	o.workflowRegistrations = append(o.workflowRegistrations, workflowReg{wf: wf, options: &opts})
}

// RegisterActivity registers an activity function.
func (o *Options) RegisterActivity(act interface{}) {
	o.activityRegistrations = append(o.activityRegistrations, activityReg{act: act})
}

// RegisterActivityWithOptions registers an activity function with options.
func (o *Options) RegisterActivityWithOptions(act interface{}, opts velocity.RegisterActivityOptions) {
	o.activityRegistrations = append(o.activityRegistrations, activityReg{act: act, options: &opts})
}

// RegisterNexusService registers a Nexus service.
func (o *Options) RegisterNexusService(svc interface{}) {
	o.nexusServiceRegistrations = append(o.nexusServiceRegistrations, svc)
}

// RunWorker starts the Lambda worker. It polls for activity tasks from the
// Velocity server and dispatches them to AWS Lambda for execution.
// This is a blocking call that runs until the context is cancelled.
func RunWorker(opts Options) error {
	return runWorkerInternal(opts)
}

// RunWorkerWithVersion starts the Lambda worker with a deployment version and
// factory function. This matches the Temporal lambda worker API for migration
// compatibility. The version parameter provides deployment info; the factory
// configures the worker options.
func RunWorkerWithVersion(version interface{}, factory func(*Options) error) error {
	opts := Options{}
	if factory != nil {
		if err := factory(&opts); err != nil {
			return fmt.Errorf("lambda worker factory failed: %w", err)
		}
	}
	return runWorkerInternal(opts)
}

func runWorkerInternal(opts Options) error {
	if opts.Client == nil {
		return fmt.Errorf("lambdaworker: Client is required")
	}
	if opts.FunctionName == "" {
		return fmt.Errorf("lambdaworker: FunctionName is required")
	}
	if opts.PollInterval == 0 {
		opts.PollInterval = 1 * time.Second
	}
	if opts.MaxConcurrent == 0 {
		opts.MaxConcurrent = 10
	}

	w := &Worker{
		opts:   opts,
		client: opts.Client,
		done:   make(chan struct{}),
	}

	return w.run(context.Background())
}

// RunWorkerWithContext starts the Lambda worker with a context for cancellation.
func RunWorkerWithContext(ctx context.Context, opts Options) error {
	if opts.Client == nil {
		return fmt.Errorf("lambdaworker: Client is required")
	}
	if opts.FunctionName == "" {
		return fmt.Errorf("lambdaworker: FunctionName is required")
	}
	if opts.PollInterval == 0 {
		opts.PollInterval = 1 * time.Second
	}
	if opts.MaxConcurrent == 0 {
		opts.MaxConcurrent = 10
	}

	w := &Worker{
		opts:   opts,
		client: opts.Client,
		done:   make(chan struct{}),
	}

	return w.run(ctx)
}

// run is the main worker loop.
func (w *Worker) run(ctx context.Context) error {
	sem := make(chan struct{}, w.opts.MaxConcurrent)

	for _, tq := range w.opts.TaskQueues {
		go w.pollLoop(ctx, tq, sem)
	}

	<-ctx.Done()
	close(w.done)
	return ctx.Err()
}

// pollLoop continuously polls for activity tasks on a task queue.
func (w *Worker) pollLoop(ctx context.Context, taskQueue string, sem chan struct{}) {
	ticker := time.NewTicker(w.opts.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			task, err := w.client.Conn().PollActivityTask(ctx, w.opts.Namespace, taskQueue)
			if err != nil {
				continue
			}
			if task == nil {
				continue
			}

			// Acquire semaphore slot
			select {
			case sem <- struct{}{}:
				go func() {
					defer func() { <-sem }()
					w.executeActivity(ctx, task)
				}()
			case <-ctx.Done():
				return
			}
		}
	}
}

// LambdaInvokeRequest is the request payload sent to the Lambda function.
type LambdaInvokeRequest struct {
	TaskToken    uint64      `json:"taskToken"`
	ActivityType string      `json:"activityType"`
	Input        []byte      `json:"input"`
	Namespace    string      `json:"namespace"`
	WorkflowKey  uint64      `json:"workflowKey"`
	StepIndex    uint32      `json:"stepIndex"`
}

// LambdaInvokeResponse is the expected response from the Lambda function.
type LambdaInvokeResponse struct {
	Result interface{} `json:"result"`
	Error  string      `json:"error,omitempty"`
}

// executeActivity dispatches an activity task to Lambda and reports the result.
func (w *Worker) executeActivity(ctx context.Context, task *velocity.ActivityTask) {
	// Build the Lambda invocation payload
	payload := LambdaInvokeRequest{
		TaskToken:    task.TaskToken,
		ActivityType: task.ActivityType,
		Input:        task.Input,
		Namespace:    w.opts.Namespace,
		WorkflowKey:  task.WorkflowKey,
		StepIndex:    task.StepIndex,
	}

	// Invoke the Lambda function via HTTP
	result, err := w.invokeLambda(ctx, payload)
	if err != nil {
		_ = w.client.Conn().RespondActivityTaskFailed(ctx, task.TaskToken, err.Error(), w.opts.Identity, w.opts.Namespace)
		return
	}

	// Serialize the result
	resultJSON, err := json.Marshal(result.Result)
	if err != nil {
		_ = w.client.Conn().RespondActivityTaskFailed(ctx, task.TaskToken, "failed to marshal result", w.opts.Identity, w.opts.Namespace)
		return
	}

	_ = w.client.Conn().RespondActivityTaskCompleted(ctx, task.TaskToken, string(resultJSON), w.opts.Identity, w.opts.Namespace)
}

// invokeLambda calls the Lambda function endpoint.
func (w *Worker) invokeLambda(ctx context.Context, payload LambdaInvokeRequest) (*LambdaInvokeResponse, error) {
	endpoint := w.opts.LambdaEndpoint
	if endpoint == "" {
		region := w.opts.LambdaRegion
		if region == "" {
			region = "us-east-1"
		}
		endpoint = fmt.Sprintf("https://lambda.%s.amazonaws.com", region)
	}

	// Validate the endpoint URL to prevent SSRF
	if err := validateLambdaEndpoint(endpoint); err != nil {
		return nil, fmt.Errorf("invalid lambda endpoint: %w", err)
	}

	invokeURL := fmt.Sprintf("%s/2015-03-31/functions/%s/invocations", endpoint, w.opts.FunctionName)

	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal lambda payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", invokeURL, jsonReader(body))
	if err != nil {
		return nil, fmt.Errorf("failed to create lambda request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	httpClient := &http.Client{Timeout: 5 * time.Minute}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("lambda invocation failed: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read lambda response: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("lambda returned status %d: %s", resp.StatusCode, string(respBody))
	}

	var result LambdaInvokeResponse
	if err := json.Unmarshal(respBody, &result); err != nil {
		return nil, fmt.Errorf("failed to unmarshal lambda result: %w", err)
	}

	return &result, nil
}

// validateLambdaEndpoint checks that the Lambda endpoint URL is safe.
func validateLambdaEndpoint(rawURL string) error {
	u, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("invalid URL: %w", err)
	}
	if u.Scheme != "https" && u.Scheme != "http" {
		return fmt.Errorf("unsupported scheme %q (only http/https allowed)", u.Scheme)
	}
	host := u.Hostname()
	if host == "" {
		return fmt.Errorf("empty host in URL")
	}
	// Block well-known metadata endpoints
	blocked := map[string]bool{
		"169.254.169.254":        true, // AWS/GCP metadata
		"metadata.google.internal": true,
		"metadata":               true,
		"100.100.100.200":        true, // Alibaba metadata
	}
	if blocked[host] {
		return fmt.Errorf("blocked host %q (SSRF protection)", host)
	}
	// Allow *.amazonaws.com and *.amazon.com without DNS checks
	if strings.HasSuffix(host, ".amazonaws.com") || strings.HasSuffix(host, ".amazon.com") {
		return nil
	}
	// For non-AWS hosts, resolve and check for private/link-local ranges
	ips, err := net.LookupIP(host)
	if err != nil {
		return nil // Allow unresolvable hosts (may work at request time)
	}
	for _, ip := range ips {
		if ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() {
			return fmt.Errorf("host %q resolves to link-local address %s", host, ip)
		}
	}
	return nil
}

// jsonReader creates an io.Reader from a byte slice.
func jsonReader(data []byte) io.Reader {
	return jsonByteReader{data: data, pos: 0}
}

type jsonByteReader struct {
	data []byte
	pos  int
}

func (r jsonByteReader) Read(p []byte) (n int, err error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	n = copy(p, r.data[r.pos:])
	r.pos += n
	return n, nil
}

// Stop stops the worker.
func (w *Worker) Stop() {
	close(w.done)
}
