package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"github.com/temporalio/omes/clioptions"
	"github.com/temporalio/omes/loadgen"
	sdkclient "github.com/velocity-workflow/sdk-go/client"
	"go.uber.org/zap"
)

// runScenarioOnlyCmd runs ONLY the scenario (no worker).
// The Docker worker handles the actual workflow execution.
func runScenarioOnlyCmd() *cobra.Command {
	var (
		serverAddress string
		namespace     string
		scenarioName  string
		runID         string
		duration      time.Duration
		iterations    int
		maxConcurrent int
		logLevel      string
		scenarioOpts  []string
	)

	cmd := &cobra.Command{
		Use:   "run-scenario-only",
		Short: "Run scenario only (worker runs separately, e.g. in Docker)",
		RunE: func(cmd *cobra.Command, args []string) error {
			return runScenarioOnly(serverAddress, namespace, scenarioName, runID,
				duration, iterations, maxConcurrent, logLevel, scenarioOpts)
		},
	}

	cmd.Flags().StringVar(&serverAddress, "server-address", "http://localhost:7233", "Bench server address")
	cmd.Flags().StringVar(&namespace, "namespace", "default", "Namespace")
	cmd.Flags().StringVar(&scenarioName, "scenario", "throughput_stress", "Scenario name")
	cmd.Flags().StringVar(&runID, "run-id", "inprocess-run", "Run ID (must match worker's task queue: omes-<run-id>)")
	cmd.Flags().DurationVar(&duration, "duration", 0, "Scenario duration (0 = use iterations)")
	cmd.Flags().IntVar(&iterations, "iterations", 10, "Scenario iterations")
	cmd.Flags().IntVar(&maxConcurrent, "max-concurrent", 5, "Max concurrent workflows")
	cmd.Flags().StringVar(&logLevel, "log-level", "info", "Log level")
	cmd.Flags().StringArrayVar(&scenarioOpts, "option", nil, "Scenario option in key=value format")

	return cmd
}

func runScenarioOnly(serverAddress, namespace, scenarioName, runID string,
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

	// Task queue must match the Docker worker's task queue
	taskQueue := loadgen.TaskQueueForRun(runID)
	logger.Infof("Running scenario %q with run-id=%q (task-queue=%s)", scenarioName, runID, taskQueue)
	logger.Infof("Connecting to bench server at %s (no local worker - Docker worker handles tasks)", serverAddress)

	// Create Velocity SDK client
	sdkClient, err := sdkclient.New(sdkclient.Options{
		HostPort:  serverAddress,
		Namespace: namespace,
	})
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}
	defer sdkClient.Close()

	// Get scenario
	scenario := loadgen.GetScenario(scenarioName)
	if scenario == nil {
		return fmt.Errorf("unknown scenario: %s", scenarioName)
	}

	// Parse scenario options
	parsedOpts := make(map[string]string)
	for _, v := range scenarioOpts {
		pieces := strings.SplitN(v, "=", 2)
		if len(pieces) != 2 {
			return fmt.Errorf("invalid option format: %q (expected key=value)", v)
		}
		parsedOpts[pieces[0]] = pieces[1]
	}

	resolvedOptions, err := scenario.ResolveOptions(parsedOpts)
	if err != nil {
		return fmt.Errorf("failed to resolve scenario options: %w", err)
	}

	// Generate execution ID
	executionID := fmt.Sprintf("exec-%d", time.Now().UnixNano())

	// Run scenario (Docker worker picks up the tasks)
	scenarioInfo := loadgen.ScenarioInfo{
		ScenarioName:   scenarioName,
		RunID:          runID,
		ExecutionID:    executionID,
		Logger:         logger,
		MetricsHandler: &noopMetricsHandler{},
		Client:         sdkClient,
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

	startTime := time.Now()
	logger.Infof("Starting scenario at %s", startTime.Format(time.RFC3339))

	executor := scenario.ExecutorFn()
	scenarioErr := executor.Run(ctx, scenarioInfo)

	elapsed := time.Since(startTime)

	if scenarioErr != nil {
		return fmt.Errorf("scenario failed: %w", scenarioErr)
	}

	logger.Infof("Scenario completed in %v", elapsed)
	fmt.Printf("\n=== BENCHMARK RESULTS ===\n")
	fmt.Printf("Scenario:      %s\n", scenarioName)
	fmt.Printf("Run ID:        %s\n", runID)
	fmt.Printf("Iterations:    %d\n", iterations)
	fmt.Printf("Concurrency:   %d\n", maxConcurrent)
	fmt.Printf("Total time:    %v\n", elapsed)
	fmt.Printf("Throughput:    %.2f workflows/sec\n", float64(iterations)/elapsed.Seconds())
	fmt.Printf("========================\n")

	return nil
}
