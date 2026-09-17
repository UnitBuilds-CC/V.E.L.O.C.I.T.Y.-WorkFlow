// Package v1 provides operator service types for the Velocity SDK API.
package operatorservice

import (
	enums "github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/enums/v1"
	nexus "github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/nexus/v1"
)

// OperatorServiceClient is the gRPC client interface for the operator service.
type OperatorServiceClient interface {
	AddSearchAttributes(req *AddSearchAttributesRequest) (*AddSearchAttributesResponse, error)
	DeleteNamespace(req *DeleteNamespaceRequest) (*DeleteNamespaceResponse, error)
	CreateNexusEndpoint(req *CreateNexusEndpointRequest) (*CreateNexusEndpointResponse, error)
}

// AddSearchAttributesRequest is the request to add search attributes.
type AddSearchAttributesRequest struct {
	Namespace        string                           `json:"namespace,omitempty"`
	SearchAttributes map[string]enums.IndexedValueType `json:"search_attributes,omitempty"`
}

// AddSearchAttributesResponse is the response from AddSearchAttributes.
type AddSearchAttributesResponse struct{}

// DeleteNamespaceRequest is the request to delete a namespace.
type DeleteNamespaceRequest struct {
	Namespace string `json:"namespace,omitempty"`
}

// DeleteNamespaceResponse is the response from DeleteNamespace.
type DeleteNamespaceResponse struct{}

// CreateNexusEndpointRequest is the request to create a Nexus endpoint.
type CreateNexusEndpointRequest struct {
	Spec *nexus.EndpointSpec `json:"spec,omitempty"`
}

// CreateNexusEndpointResponse is the response from CreateNexusEndpoint.
type CreateNexusEndpointResponse struct{}
