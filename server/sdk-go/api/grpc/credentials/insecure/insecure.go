// Package insecure provides gRPC-compatible transport credentials for the Velocity SDK.
// It mirrors the google.golang.org/grpc/credentials/insecure API so that migrated
// code compiles without changes. Since Velocity uses HTTP, these are no-op shims.
package insecure

import "crypto/tls"

// Credentials is a no-op transport credentials type for migration compatibility.
type Credentials struct{}

// NewCredentials returns a no-op credentials instance, matching the gRPC API.
func NewCredentials() Credentials {
	return Credentials{}
}

// TLSConfig returns nil since Velocity uses HTTP transport.
func (c Credentials) TLSConfig() *tls.Config {
	return nil
}
