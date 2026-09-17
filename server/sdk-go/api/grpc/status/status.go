// Package status provides gRPC-compatible status error utilities for the Velocity SDK.
// It mirrors the google.golang.org/grpc/status API so that migrated code compiles
// without changes. Error classification is performed by inspecting error messages
// for HTTP/gRPC status patterns.
package status

import (
	"fmt"

	"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/grpc/codes"
)

// Status represents a gRPC-compatible status with a code and message.
type Status struct {
	code codes.Code
	msg  string
}

// Code returns the status code.
func (s *Status) Code() codes.Code { return s.code }

// Message returns the status message.
func (s *Status) Message() string { return s.msg }

// String returns a human-readable representation.
func (s *Status) String() string { return fmt.Sprintf("rpc error: code = %s desc = %s", codeName(s.code), s.msg) }

// Error implements the error interface.
func (s *Status) Error() string { return s.String() }

// Code extracts the gRPC status code from an error.
// If the error is nil, OK is returned. If the error is already a *Status,
// its code is returned. Otherwise, the error message is inspected for patterns.
func Code(err error) codes.Code {
	if err == nil {
		return codes.OK
	}
	if s, ok := err.(*Status); ok {
		return s.code
	}
	return codeFromMessage(err.Error())
}

// FromError converts an error to a *Status. If the error is nil, returns (OK, true).
// If the error is already a *Status, it is returned directly. Otherwise, the error
// message is inspected to determine an appropriate code.
func FromError(err error) (*Status, bool) {
	if err == nil {
		return &Status{code: codes.OK}, true
	}
	if s, ok := err.(*Status); ok {
		return s, true
	}
	return &Status{code: codeFromMessage(err.Error()), msg: err.Error()}, true
}

// Error creates a new error from a code and message.
func Error(c codes.Code, msg string) error {
	return &Status{code: c, msg: msg}
}

// Errorf creates a new formatted error from a code and format string.
func Errorf(c codes.Code, format string, args ...any) error {
	return &Status{code: c, msg: fmt.Sprintf(format, args...)}
}

// New creates a new Status from a code and message.
func New(c codes.Code, msg string) *Status {
	return &Status{code: c, msg: msg}
}

// codeFromMessage inspects an error message for patterns that indicate a gRPC code.
func codeFromMessage(msg string) codes.Code {
	switch {
	case contains(msg, "not found"):
		return codes.NotFound
	case contains(msg, "already exists"):
		return codes.AlreadyExists
	case contains(msg, "permission denied"):
		return codes.PermissionDenied
	case contains(msg, "unauthenticated"):
		return codes.Unauthenticated
	case contains(msg, "unimplemented"):
		return codes.Unimplemented
	case contains(msg, "invalid argument"):
		return codes.InvalidArgument
	case contains(msg, "deadline"):
		return codes.DeadlineExceeded
	case contains(msg, "resource exhausted"):
		return codes.ResourceExhausted
	case contains(msg, "aborted"):
		return codes.Aborted
	case contains(msg, "failed precondition"):
		return codes.FailedPrecondition
	case contains(msg, "unavailable"):
		return codes.Unavailable
	case contains(msg, "internal"):
		return codes.Internal
	case contains(msg, "canceled"), contains(msg, "cancelled"):
		return codes.Canceled
	case contains(msg, "data loss"):
		return codes.DataLoss
	case contains(msg, "out of range"):
		return codes.OutOfRange
	default:
		return codes.Unknown
	}
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && searchString(s, substr)
}

func searchString(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

func codeName(c codes.Code) string {
	switch c {
	case codes.OK:
		return "OK"
	case codes.Canceled:
		return "Canceled"
	case codes.Unknown:
		return "Unknown"
	case codes.InvalidArgument:
		return "InvalidArgument"
	case codes.DeadlineExceeded:
		return "DeadlineExceeded"
	case codes.NotFound:
		return "NotFound"
	case codes.AlreadyExists:
		return "AlreadyExists"
	case codes.PermissionDenied:
		return "PermissionDenied"
	case codes.ResourceExhausted:
		return "ResourceExhausted"
	case codes.FailedPrecondition:
		return "FailedPrecondition"
	case codes.Aborted:
		return "Aborted"
	case codes.OutOfRange:
		return "OutOfRange"
	case codes.Unimplemented:
		return "Unimplemented"
	case codes.Internal:
		return "Internal"
	case codes.Unavailable:
		return "Unavailable"
	case codes.DataLoss:
		return "DataLoss"
	case codes.Unauthenticated:
		return "Unauthenticated"
	default:
		return "Unknown"
	}
}
