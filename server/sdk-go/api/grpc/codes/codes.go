// Package codes provides gRPC-compatible error code constants for the Velocity SDK.
// These constants mirror the gRPC status codes so that migrated code compiles
// without changes. The underlying values are identical.
package codes

// Code is a gRPC status code type alias for migration compatibility.
type Code = int32

// gRPC status code constants. These match the values from google.golang.org/grpc/codes.
const (
	OK                 Code = 0
	Canceled           Code = 1
	Unknown            Code = 2
	InvalidArgument    Code = 3
	DeadlineExceeded   Code = 4
	NotFound           Code = 5
	AlreadyExists      Code = 6
	PermissionDenied   Code = 7
	ResourceExhausted  Code = 8
	FailedPrecondition Code = 9
	Aborted            Code = 10
	OutOfRange         Code = 11
	Unimplemented      Code = 12
	Internal           Code = 13
	Unavailable        Code = 14
	DataLoss           Code = 15
	Unauthenticated    Code = 16
)
