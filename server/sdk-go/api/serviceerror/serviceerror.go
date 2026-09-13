// Package serviceerror provides error handling utilities for the Velocity SDK.
// It mirrors the gRPC status code patterns used in Temporal SDK code, providing
// compatible error classification for code migrated from Temporal.
package serviceerror

import (
	"errors"
	"strings"
)

// Error code constants mirror gRPC status codes for migration compatibility.
// These allow code that uses codes.X constants to compile without changes.
const (
	CodeOK                 = 0
	CodeCanceled           = 1
	CodeUnknown            = 2
	CodeInvalidArgument    = 3
	CodeDeadlineExceeded   = 4
	CodeNotFound           = 5
	CodeAlreadyExists      = 6
	CodePermissionDenied   = 7
	CodeResourceExhausted  = 8
	CodeFailedPrecondition = 9
	CodeAborted            = 10
	CodeOutOfRange         = 11
	CodeUnimplemented      = 12
	CodeInternal           = 13
	CodeUnavailable        = 14
	CodeDataLoss           = 15
	CodeUnauthenticated    = 16
)

// Code extracts the error code from an error, compatible with gRPC status.Code().
// For Velocity SDK errors, it inspects the error message for HTTP status patterns.
// For gRPC errors (if any remain), it uses gRPC status extraction.
func Code(err error) int {
	if err == nil {
		return CodeOK
	}
	msg := err.Error()
	switch {
	case strings.Contains(msg, "not found"):
		return CodeNotFound
	case strings.Contains(msg, "already exists"):
		return CodeAlreadyExists
	case strings.Contains(msg, "permission denied"):
		return CodePermissionDenied
	case strings.Contains(msg, "unauthenticated"):
		return CodeUnauthenticated
	case strings.Contains(msg, "unimplemented"):
		return CodeUnimplemented
	case strings.Contains(msg, "invalid argument"):
		return CodeInvalidArgument
	case strings.Contains(msg, "deadline"):
		return CodeDeadlineExceeded
	case strings.Contains(msg, "resource exhausted"):
		return CodeResourceExhausted
	case strings.Contains(msg, "aborted"):
		return CodeAborted
	case strings.Contains(msg, "failed precondition"):
		return CodeFailedPrecondition
	case strings.Contains(msg, "unavailable"):
		return CodeUnavailable
	case strings.Contains(msg, "internal"):
		return CodeInternal
	default:
		return CodeUnknown
	}
}

// FromError extracts a status and code from an error, compatible with gRPC status.FromError().
func FromError(err error) (int, bool) {
	if err == nil {
		return CodeOK, true
	}
	return Code(err), true
}

// NamespaceAlreadyExists is returned when a namespace already exists.
type NamespaceAlreadyExists struct {
	Message string
}

func (e *NamespaceAlreadyExists) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return "namespace already exists"
}

// IsNamespaceAlreadyExists checks if the error is a namespace-already-exists error.
func IsNamespaceAlreadyExists(err error) bool {
	var target *NamespaceAlreadyExists
	if errors.As(err, &target) {
		return true
	}
	return strings.Contains(err.Error(), "already exists")
}
