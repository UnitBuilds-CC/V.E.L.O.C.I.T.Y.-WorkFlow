// Package metadata provides gRPC-compatible metadata utilities for the Velocity SDK.
// It mirrors the google.golang.org/grpc/metadata API so that migrated code compiles
// without changes. Metadata is stored in context for Velocity to extract when needed.
package metadata

import "context"

type mdKey struct{}

// MD is a mapping from metadata keys to values.
type MD map[string][]string

// New creates an MD from key-value pairs.
func New(m map[string]string) MD {
	md := make(MD, len(m))
	for k, v := range m {
		md[k] = []string{v}
	}
	return md
}

// Pairs returns an MD from alternating key-value pairs.
func Pairs(kv ...string) MD {
	md := make(MD, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		md[kv[i]] = append(md[kv[i]], kv[i+1])
	}
	return md
}

// AppendToOutgoingContext adds key-value pairs to the outgoing metadata in the context.
// This is compatible with the gRPC metadata.AppendToOutgoingContext API.
func AppendToOutgoingContext(ctx context.Context, kv ...string) context.Context {
	md, _ := FromOutgoingContext(ctx)
	newMD := make(MD, len(md))
	for k, v := range md {
		newMD[k] = v
	}
	for i := 0; i+1 < len(kv); i += 2 {
		newMD[kv[i]] = append(newMD[kv[i]], kv[i+1])
	}
	return context.WithValue(ctx, mdKey{}, newMD)
}

// NewOutgoingContext creates a context with the given outgoing metadata.
func NewOutgoingContext(ctx context.Context, md MD) context.Context {
	return context.WithValue(ctx, mdKey{}, md)
}

// FromOutgoingContext extracts the outgoing metadata from the context.
func FromOutgoingContext(ctx context.Context) (MD, bool) {
	md, ok := ctx.Value(mdKey{}).(MD)
	return md, ok
}
