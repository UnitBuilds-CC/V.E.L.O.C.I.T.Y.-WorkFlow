package harness

import (
	"os"

	"github.com/velocity-workflow/sdk-go/contrib/aws/lambdaworker"
	sdkworker "github.com/velocity-workflow/sdk-go"
)

// LambdaWorkerFactory configures a Temporal Lambda worker. The AWS Lambda
// worker runtime owns client/worker construction and shutdown.
type LambdaWorkerFactory func(*lambdaworker.Options) error

func runLambdaWorker(factory LambdaWorkerFactory) error {
	if factory == nil {
		return nil
	}
	version := sdkworker.WorkerDeploymentVersion{
		DeploymentName: os.Getenv("TEMPORAL_OMES_DEPLOYMENT_NAME"),
		BuildID:        os.Getenv("TEMPORAL_OMES_BUILD_ID"),
	}
	lambdaworker.RunWorkerWithVersion(version, factory)
	return nil
}
