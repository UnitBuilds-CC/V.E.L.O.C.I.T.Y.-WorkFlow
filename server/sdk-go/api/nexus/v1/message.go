// Package v1 provides nexus API types for the Velocity SDK.
package nexus

// Endpoint represents a Nexus endpoint.
type Endpoint struct {
	Version int64       `json:"version,omitempty"`
	Spec    *EndpointSpec `json:"spec,omitempty"`
}

// EndpointSpec describes a Nexus endpoint.
type EndpointSpec struct {
	Name        string          `json:"name,omitempty"`
	Description string          `json:"description,omitempty"`
	Target      *EndpointTarget `json:"target,omitempty"`
}

// EndpointTarget is the target of a Nexus endpoint.
type EndpointTarget struct {
	Variant isEndpointTarget_Variant `json:"variant,omitempty"`
}

type isEndpointTarget_Variant interface {
	isEndpointTarget_Variant()
}

// EndpointTarget_Worker_ is the worker variant wrapper.
type EndpointTarget_Worker_ struct {
	Worker *EndpointTarget_Worker `json:"worker,omitempty"`
}

func (*EndpointTarget_Worker_) isEndpointTarget_Variant() {}

// EndpointTarget_Worker contains worker target details.
type EndpointTarget_Worker struct {
	Namespace string `json:"namespace,omitempty"`
	TaskQueue string `json:"task_queue,omitempty"`
	Identity  string `json:"identity,omitempty"`
}
