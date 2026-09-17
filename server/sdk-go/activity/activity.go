// Package activity provides activity-related functions for the Velocity SDK.
// It mirrors the Temporal sdk/activity import path for migration compatibility.
package activity

import (
	"errors"

	velocity "github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go"
)

// Context is an alias for velocity.ActivityContext, enabling activity.Context usage.
// Note: In Temporal, activity.Context is an interface. In Velocity, we use *ActivityContext
// for compatibility. Code that uses activity.Context as a type will need to use
// *velocity.ActivityContext instead.
type Context = velocity.ActivityContext

// RegisterOptions contains options for registering an activity with a worker.
type RegisterOptions = velocity.RegisterActivityOptions

// GetInfo returns activity information from the given context.
// This is a drop-in replacement for activity.GetInfo(ctx).
func GetInfo(ctx interface{}) *velocity.ActivityContext {
	return velocity.GetActivityInfo(ctx)
}

// Heartbeat records a heartbeat for the current activity.
// This is a drop-in replacement for activity.Heartbeat(ctx, details...).
func Heartbeat(ctx interface{}, details ...interface{}) {
	velocity.ActivityHeartbeat(ctx, details...)
}

// RecordHeartbeat records a heartbeat (alias for Heartbeat).
func RecordHeartbeat(ctx interface{}, details ...interface{}) {
	velocity.ActivityHeartbeat(ctx, details...)
}

// ErrResultPending is returned when an activity result is pending (async completion).
var ErrResultPending = errors.New("result pending")
