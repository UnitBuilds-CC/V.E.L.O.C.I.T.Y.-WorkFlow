// Package relay provides relay/nexus operation support for the Velocity SDK.
package relay

import (
	velocity "github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go"
	"github.com/nexus-rpc/sdk-go/nexus"
)

// WorkflowRunOperation represents a relay workflow run operation.
type WorkflowRunOperation struct {
	nexus.UnimplementedOperation[any, any]
	name       string
	workflowFn interface{}
	optionsFn  interface{}
}

// NewWorkflowRunOperation creates a new workflow run operation for relay/nexus.
// Parameters:
//   - name: the operation name
//   - workflowFn: the workflow function to execute
//   - optionsFn: a function (ctx, input, opts) -> (StartWorkflowOptions, error)
func NewWorkflowRunOperation(name string, workflowFn interface{}, optionsFn interface{}) *WorkflowRunOperation {
	return &WorkflowRunOperation{
		name:       name,
		workflowFn: workflowFn,
		optionsFn:  optionsFn,
	}
}

// GetName returns the operation name.
func (o *WorkflowRunOperation) GetName() string {
	return o.name
}

// Name returns the operation name (satisfies nexus.RegisterableOperation).
func (o *WorkflowRunOperation) Name() string {
	return o.name
}

// StartWorkflowOptionsResolver is a function that resolves start workflow options.
type StartWorkflowOptionsResolver func(input interface{}) (velocity.StartWorkflowOptions, error)
