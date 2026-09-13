package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/spf13/cobra"
	"github.com/temporalio/omes/clioptions"
	"github.com/temporalio/omes/loadgen"
	"github.com/temporalio/omes/workers/go/workerlib/ebbandflow"
	"github.com/temporalio/omes/workers/go/workerlib/kitchensink"
	"github.com/temporalio/omes/workers/go/workerlib/schedulerstress"
	velocity "github.com/velocity-workflow/sdk-go"
	"github.com/velocity-workflow/sdk-go/activity"
	"github.com/velocity-workflow/sdk-go/client"
	sdkclient "github.com/velocity-workflow/sdk-go/client"
	sdkworker "github.com/velocity-workflow/sdk-go"
	"github.com/velocity-workflow/sdk-go/workflow"
	"go.uber.org/zap"
)

// runInProcessCmd runs the worker and scenario in the same process.
// This avoids the need to build a separate worker binary.
func runInProcessCmd() *cobra.Command {
	var (
		serverAddress string
		namespace     string
		taskQueue     string
		scenarioName  string
		runID         string
		duration      time.Duration
		iterations    int
		maxConcurrent int
		logLevel      string
		scenarioOpts  []string
	)

	cmd := &cobra.Command{
		Use:   "run-inprocess",
		Short: "Run worker and scenario in the same process (for Velocity bench-server)",
		RunE: func(cmd *cobra.Command, args []string) error {
			return runInProcess(serverAddress, namespace, taskQueue, scenarioName, runID,
				duration, iterations, maxConcurrent, logLevel, scenarioOpts)
		},
	}

	cmd.Flags().StringVar(&serverAddress, "server-address", "http://localhost:7233", "Bench server address")
	cmd.Flags().StringVar(&namespace, "namespace", "default", "Namespace")
	cmd.Flags().StringVar(&taskQueue, "task-queue", "omes-test", "Task queue name (ignored, derived from run-id)")
	cmd.Flags().StringVar(&scenarioName, "scenario", "throughput_stress", "Scenario name")
	cmd.Flags().StringVar(&runID, "run-id", "inprocess-run", "Run ID (task queue = omes-<run-id>)")
	cmd.Flags().DurationVar(&duration, "duration", 30*time.Second, "Scenario duration")
	cmd.Flags().IntVar(&iterations, "iterations", 0, "Scenario iterations (0 = use duration)")
	cmd.Flags().IntVar(&maxConcurrent, "max-concurrent", 10, "Max concurrent workflows")
	cmd.Flags().StringVar(&logLevel, "log-level", "info", "Log level")
	cmd.Flags().StringArrayVar(&scenarioOpts, "option", nil, "Scenario option in key=value format")

	return cmd
}

func runInProcess(serverAddress, namespace, taskQueue, scenarioName, runID string,
	duration time.Duration, iterations, maxConcurrent int, logLevel string,
	scenarioOpts []string) error {

	// Setup logger
	var logger *zap.SugaredLogger
	switch logLevel {
	case "debug":
		cfg := zap.NewDevelopmentConfig()
		l, _ := cfg.Build()
		logger = l.Sugar()
	default:
		cfg := zap.NewProductionConfig()
		cfg.Level.SetLevel(zap.InfoLevel)
		l, _ := cfg.Build()
		logger = l.Sugar()
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle signals
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigCh
		logger.Info("Received signal, shutting down...")
		cancel()
	}()

	// Use the OMES task queue naming convention so worker and scenario agree
	taskQueue = loadgen.TaskQueueForRun(runID)

	// Create Velocity SDK client
	logger.Infof("Connecting to bench server at %s", serverAddress)
	client, err := sdkclient.New(sdkclient.Options{
		HostPort:  serverAddress,
		Namespace: namespace,
	})
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}
	defer client.Close()

	// Start worker
	logger.Infof("Starting worker on task queue %s", taskQueue)
	w := sdkworker.New(client, taskQueue, sdkworker.Options{})

	// Register workflows and activities (same as workers/go/apps/worker/worker.go)
	ebbFlowActivities := ebbandflow.Activities{}
	clientActivities := kitchensink.ClientActivities{Client: client}
	service := nexus.NewService(kitchensink.KitchenSinkServiceName)
	for _, op := range []nexus.RegisterableOperation{
		kitchensink.EchoSyncOperation,
		kitchensink.EchoAsyncOperation,
	} {
		if err := service.Register(op); err != nil {
			return fmt.Errorf("failed to register nexus operation: %w", err)
		}
	}

	w.RegisterWorkflowWithOptions(kitchensink.KitchenSinkWorkflow, workflow.RegisterOptions{Name: "kitchenSink"})
	w.RegisterActivityWithOptions(kitchensink.Noop, activity.RegisterOptions{Name: "noop"})
	w.RegisterActivityWithOptions(kitchensink.Delay, activity.RegisterOptions{Name: "delay"})
	w.RegisterActivityWithOptions(kitchensink.Payload, activity.RegisterOptions{Name: "payload"})
	w.RegisterActivityWithOptions(kitchensink.RetryableError, activity.RegisterOptions{Name: "retryable_error"})
	w.RegisterActivityWithOptions(kitchensink.Timeout, activity.RegisterOptions{Name: "timeout"})
	w.RegisterActivityWithOptions(kitchensink.Heartbeat, activity.RegisterOptions{Name: "heartbeat"})
	w.RegisterActivityWithOptions(clientActivities.ExecuteClientActivity, activity.RegisterOptions{Name: "client"})
	w.RegisterWorkflow(kitchensink.NexusHandlerWorkflow)
	w.RegisterWorkflowWithOptions(ebbandflow.EbbAndFlowTrackWorkflow, workflow.RegisterOptions{Name: "ebbAndFlowTrack"})
	w.RegisterActivity(&ebbFlowActivities)
	w.RegisterWorkflowWithOptions(schedulerstress.NoopScheduledWorkflow, workflow.RegisterOptions{Name: "NoopScheduledWorkflow"})
	w.RegisterWorkflowWithOptions(schedulerstress.SleepScheduledWorkflow, workflow.RegisterOptions{Name: "SleepScheduledWorkflow"})
	w.RegisterNexusService(service)

	// Start worker in background
	stopCh := make(chan any)
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- w.Run(stopCh)
	}()

	// Give worker time to start polling
	time.Sleep(500 * time.Millisecond)
	logger.Info("Worker started, running scenario...")

	// Parse scenario options
	scenario := loadgen.GetScenario(scenarioName)
	if scenario == nil {
		close(stopCh)
		return fmt.Errorf("unknown scenario: %s", scenarioName)
	}

	parsedOpts := make(map[string]string)
	for _, v := range scenarioOpts {
		pieces := strings.SplitN(v, "=", 2)
		if len(pieces) != 2 {
			close(stopCh)
			return fmt.Errorf("invalid option format: %q (expected key=value)", v)
		}
		parsedOpts[pieces[0]] = pieces[1]
	}

	resolvedOptions, err := scenario.ResolveOptions(parsedOpts)
	if err != nil {
		close(stopCh)
		return fmt.Errorf("failed to resolve scenario options: %w", err)
	}

	// Generate execution ID
	executionID := fmt.Sprintf("exec-%d", time.Now().UnixNano())

	// Run scenario
	scenarioInfo := loadgen.ScenarioInfo{
		ScenarioName:   scenarioName,
		RunID:          runID,
		ExecutionID:    executionID,
		Logger:         logger,
		MetricsHandler: &noopMetricsHandler{},
		Client:         client,
		ClientOptions: clioptions.ClientOptions{
			Address:   serverAddress,
			Namespace: namespace,
		},
		Configuration: loadgen.RunConfiguration{
			Iterations:                    iterations,
			Duration:                      duration,
			MaxConcurrent:                 maxConcurrent,
			DoNotRegisterSearchAttributes: true,
		},
		Options:   resolvedOptions,
		Namespace: namespace,
	}

	executor := scenario.ExecutorFn()
	scenarioErr := executor.Run(ctx, scenarioInfo)

	// Stop worker
	close(stopCh)
	select {
	case workerErr := <-workerDone:
		if workerErr != nil {
			logger.Errorf("Worker error: %v", workerErr)
		}
	case <-time.After(5 * time.Second):
		logger.Warn("Worker did not stop within 5 seconds")
	}

	if scenarioErr != nil {
		return fmt.Errorf("scenario failed: %w", scenarioErr)
	}
	return nil
}

// noopMetricsHandler is a no-op implementation of client.MetricsHandler
type noopMetricsHandler struct{}

func (n *noopMetricsHandler) Counter(name string) client.MetricsCounter {
	return &noopCounter{}
}
func (n *noopMetricsHandler) Gauge(name string) client.MetricsGauge {
	return &noopGauge{}
}
func (n *noopMetricsHandler) Timer(name string) client.MetricsTimer {
	return &noopTimer{}
}
func (n *noopMetricsHandler) WithTags(tags map[string]string) client.MetricsHandler {
	return n
}

type noopCounter struct{}
func (n *noopCounter) Inc(v int64) {}

type noopGauge struct{}
func (n *noopGauge) Set(v float64) {}
func (n *noopGauge) Update(v float64) {}

type noopTimer struct{}
func (n *noopTimer) Record(v time.Duration) {}

// Ensure we use the velocity import
var _ = velocity.DefaultVersion
