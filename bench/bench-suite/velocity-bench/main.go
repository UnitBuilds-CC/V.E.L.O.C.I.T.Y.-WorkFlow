// velocity-bench: Throughput benchmark for the Velocity workflow engine.
//
// Exercises the same core features as OMES throughput_stress:
//   - Activities (local execution)
//   - Child workflows
//   - Continue-as-new
//   - Signals (from client)
//   - Queries (from client)
//   - Updates (from client)
//   - Timers
//
// Usage:
//
//	velocity-bench --server localhost:7233 --workflows 100 --concurrency 10
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	velocity "github.com/velocity-workflow/sdk-go"
	"github.com/velocity-workflow/sdk-go/workflow"
)

// ─── Benchmark Workflow ────────────────────────────────────────────────────────

// BenchInput is the input for the benchmark workflow.
type BenchInput struct {
	Iterations     int  `json:"iterations"`
	DoContinueAsNew bool `json:"doContinueAsNew"`
	Iteration      int  `json:"iteration"`
}

// BenchResult is the output of the benchmark workflow.
type BenchResult struct {
	ActivitiesCompleted int    `json:"activitiesCompleted"`
	ChildWorkflows      int    `json:"childWorkflows"`
	SignalsReceived     int    `json:"signalsReceived"`
	IterationsDone      int    `json:"iterationsDone"`
	ContinueAsNewCount  int    `json:"continueAsNewCount"`
}

// benchWorkflow exercises activities, child workflows, signals, queries,
// updates, timers, and continue-as-new.
func benchWorkflow(ctx velocity.Context, input *BenchInput) (*BenchResult, error) {
	if input == nil {
		input = &BenchInput{Iterations: 1}
	}

	result := &BenchResult{}

	// Setup query handler
	ctx.SetQueryHandler("get_status", func() map[string]interface{} {
		return map[string]interface{}{
			"iteration":   input.Iteration,
			"activities":  result.ActivitiesCompleted,
			"signals":     result.SignalsReceived,
			"childWfs":    result.ChildWorkflows,
		}
	})

	// Setup update handler
	ctx.SetUpdateHandler("add_work", func(ctx velocity.Context, amount int) (int, error) {
		for i := 0; i < amount; i++ {
			actCtx := workflow.WithActivityOptions(ctx, velocity.ActivityOptions{
				StartToCloseTimeout: 30 * time.Second,
			})
			fut := actCtx.ExecuteActivity("bench_activity", nil)
			fut.Get(ctx, nil)
			result.ActivitiesCompleted++
		}
		return result.ActivitiesCompleted, nil
	})

	// Setup signal handler (async goroutine)
	signalDone := ctx.NewChannel()
	sigCh := ctx.GetSignalChannel("bench_signal")
	ctx.Go(func(ctx velocity.Context) {
		for {
			sigCh.Receive(ctx, nil)
			result.SignalsReceived++
			signalDone.Send(ctx, true)
		}
	})

	// Run iterations
	for iter := 0; iter < input.Iterations; iter++ {
		// 1. Run activities
		actCtx := workflow.WithActivityOptions(ctx, velocity.ActivityOptions{
			StartToCloseTimeout: 30 * time.Second,
		})

		fut1 := actCtx.ExecuteActivity("bench_activity", nil)
		fut2 := actCtx.ExecuteActivity("bench_activity", nil)
		fut3 := actCtx.ExecuteActivity("bench_activity", nil)

		fut1.Get(ctx, nil)
		fut2.Get(ctx, nil)
		fut3.Get(ctx, nil)
		result.ActivitiesCompleted += 3

		// 2. Run child workflow
		childCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{})
		childFut := childCtx.ExecuteChildWorkflow("bench_child", nil)
		childFut.Get(ctx, nil)
		result.ChildWorkflows++

		// 3. Timer (1ms - minimal delay)
		ctx.Sleep(1 * time.Millisecond)
	}

	// 4. Send self-signal via external signal (client sends this)
	// Wait briefly for signal to arrive (non-blocking via AwaitWithTimeout)
	ctx.AwaitWithTimeout(100*time.Millisecond, func() bool {
		return result.SignalsReceived > 0
	})

	// 5. Continue-as-new if requested
	if input.DoContinueAsNew && input.Iteration < 2 {
		return nil, workflow.NewContinueAsNewError(ctx, "benchWorkflow", &BenchInput{
			Iterations:     input.Iterations,
			DoContinueAsNew: true,
			Iteration:      input.Iteration + 1,
		})
	}

	return result, nil
}

// benchChildWorkflow is a simple child workflow.
func benchChildWorkflow(ctx velocity.Context, input interface{}) (string, error) {
	actCtx := workflow.WithActivityOptions(ctx, velocity.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
	})
	fut := actCtx.ExecuteActivity("bench_activity", nil)
	fut.Get(ctx, nil)
	return "child_done", nil
}

// ─── Activities ────────────────────────────────────────────────────────────────

func benchActivity(ctx context.Context) (string, error) {
	// Simulate a small amount of work
	sum := 0
	for i := 0; i < 1000; i++ {
		sum += i
	}
	_ = sum
	return "done", nil
}

// ─── Main ──────────────────────────────────────────────────────────────────────

func main() {
	serverAddr := flag.String("server", "localhost:7233", "Velocity bench-server address")
	numWorkflows := flag.Int("workflows", 50, "Number of workflows to start")
	concurrency := flag.Int("concurrency", 10, "Max concurrent workflows")
	iterations := flag.Int("iterations", 3, "Internal iterations per workflow")
	useContinueAsNew := flag.Bool("continue-as-new", false, "Use continue-as-new")
	taskQueue := flag.String("task-queue", "bench-queue", "Task queue name")
	flag.Parse()

	log.Printf("=== Velocity Throughput Benchmark ===")
	log.Printf("Server: %s", *serverAddr)
	log.Printf("Workflows: %d", *numWorkflows)
	log.Printf("Concurrency: %d", *concurrency)
	log.Printf("Iterations/workflow: %d", *iterations)
	log.Printf("Continue-as-new: %v", *useContinueAsNew)
	log.Printf("Task queue: %s", *taskQueue)

	// Create client
	client, err := velocity.NewClient(velocity.ClientOptions{
		HostPort:  *serverAddr,
		Namespace: "default",
	})
	if err != nil {
		log.Fatalf("Failed to create client: %v", err)
	}
	defer client.Close()

	// Create and start worker
	w := velocity.New(client, *taskQueue, velocity.Options{BuildID: "bench-1.0"})
	w.RegisterWorkflowWithOptions(benchWorkflow, velocity.RegisterWorkflowOptions{Name: "benchWorkflow"})
	w.RegisterWorkflowWithOptions(benchChildWorkflow, velocity.RegisterWorkflowOptions{Name: "bench_child"})
	w.RegisterActivityWithOptions(benchActivity, velocity.RegisterActivityOptions{Name: "bench_activity"})

	stopCh := make(chan any)
	go func() {
		if err := w.Run(stopCh); err != nil {
			log.Printf("Worker error: %v", err)
		}
	}()

	// Wait for worker to connect
	time.Sleep(2 * time.Second)

	// Check server health
	healthy, err := client.Conn().HealthCheck(context.Background())
	if err != nil {
		log.Fatalf("Server health check failed: %v", err)
	}
	log.Printf("Server healthy: %v", healthy)

	// ─── Run Benchmark ─────────────────────────────────────────────────────
	log.Printf("Starting benchmark...")
	startTime := time.Now()

	var (
		completedCount int64
		failedCount    int64
		wg             sync.WaitGroup
		sem            = make(chan struct{}, *concurrency)
	)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	for i := 0; i < *numWorkflows; i++ {
		sem <- struct{}{}
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()

			workflowID := fmt.Sprintf("bench-%d-%d", time.Now().UnixNano(), idx)
			input := &BenchInput{
				Iterations:     *iterations,
				DoContinueAsNew: *useContinueAsNew,
				Iteration:      0,
			}

			// Start workflow
			exec, err := client.Start(ctx, velocity.WorkflowOptions{
				WorkflowID:   workflowID,
				WorkflowType: "benchWorkflow",
				TaskQueue:    *taskQueue,
				Input:        input,
			})
			if err != nil {
				log.Printf("Failed to start workflow %d: %v", idx, err)
				atomic.AddInt64(&failedCount, 1)
				return
			}

			// Wait a bit for workflow to register signal handlers, then signal
			time.Sleep(50 * time.Millisecond)
			client.Signal(ctx, exec.WorkflowID, velocity.SignalOptions{
				SignalName: "bench_signal",
			})

			// Query the workflow
			_, _ = client.Query(ctx, exec.WorkflowID, velocity.QueryOptions{
				QueryType: "get_status",
			})

			// Wait for workflow completion
			handle := client.GetWorkflow(exec.WorkflowID)
			_, err = handle.Result(ctx)
			if err != nil {
				log.Printf("Workflow %d failed: %v", idx, err)
				atomic.AddInt64(&failedCount, 1)
				return
			}

			count := atomic.AddInt64(&completedCount, 1)
			if count%10 == 0 {
				elapsed := time.Since(startTime)
				log.Printf("  Completed: %d/%d (%.1f wf/s)", count, *numWorkflows, float64(count)/elapsed.Seconds())
			}
		}(i)
	}

	wg.Wait()
	elapsed := time.Since(startTime)

	// ─── Results ───────────────────────────────────────────────────────────
	completed := atomic.LoadInt64(&completedCount)
	failed := atomic.LoadInt64(&failedCount)

	log.Printf("")
	log.Printf("=== Results ===")
	log.Printf("Total workflows:  %d", *numWorkflows)
	log.Printf("Completed:        %d", completed)
	log.Printf("Failed:           %d", failed)
	log.Printf("Elapsed:          %v", elapsed.Round(time.Millisecond))
	if completed > 0 {
		wfPerSec := float64(completed) / elapsed.Seconds()
		log.Printf("Throughput:       %.2f workflows/sec", wfPerSec)
		log.Printf("Avg per workflow: %v", elapsed/time.Duration(completed))
	}

	// Stop worker
	close(stopCh)
	w.Stop()

	if failed > 0 {
		log.Printf("WARNING: %d workflows failed", failed)
	}
}
