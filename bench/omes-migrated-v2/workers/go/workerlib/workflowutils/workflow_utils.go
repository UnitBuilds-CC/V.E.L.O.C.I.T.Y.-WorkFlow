package workflowutils

import (
	"fmt"

	"github.com/velocity-workflow/sdk-go/workflow"
)

// RunConcurrently runs the given functions concurrently, waiting for all to complete.
// Returns early if any of the functions return an error.
func RunConcurrently(ctx workflow.Context, funcs ...func(workflow.Context) error) error {
	completed := 0
	var innerErr error
	for _, f := range funcs {
		ctx.Go( func(ctx workflow.Context) {
			if err := f(ctx); err != nil {
				innerErr = err
			}
			completed++
		})
	}

	awaitErr := ctx.Await( func() bool { return completed == len(funcs) || innerErr != nil })
	if awaitErr != nil {
		return fmt.Errorf("failed waiting on concurrent funcs: %w", awaitErr)
	}
	if innerErr != nil {
		return fmt.Errorf("error within concurrent funcs: %w", innerErr)
	}
	return nil
}
