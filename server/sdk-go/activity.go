package velocity

import (
	"context"
	"fmt"
	"sync"
)

// activityContextKey is used to store *ActivityContext in a context.Context.
type activityContextKey struct{}

// ActivityFunction represents an activity function.
type ActivityFunction func(ctx *ActivityContext, input interface{}) (interface{}, error)

// activityRegistry stores registered activities.
var (
	activityRegistry = make(map[string]ActivityFunction)
	activityMutex    sync.RWMutex
)

// RegisterActivity registers an activity function.
func RegisterActivity(name string, fn ActivityFunction) {
	activityMutex.Lock()
	defer activityMutex.Unlock()
	activityRegistry[name] = fn
}

// GetActivity retrieves a registered activity function.
func GetActivity(name string) (ActivityFunction, bool) {
	activityMutex.RLock()
	defer activityMutex.RUnlock()
	fn, ok := activityRegistry[name]
	return fn, ok
}

// HasActivity checks if an activity is registered.
func HasActivity(name string) bool {
	activityMutex.RLock()
	defer activityMutex.RUnlock()
	_, ok := activityRegistry[name]
	return ok
}

// ClearActivities removes all registered activities (useful for testing).
func ClearActivities() {
	activityMutex.Lock()
	defer activityMutex.Unlock()
	activityRegistry = make(map[string]ActivityFunction)
}

// Activity provides helper methods for activity execution.
type Activity struct{}

// Heartbeat records a heartbeat for the current activity.
func (a *Activity) Heartbeat(details interface{}) {
	// In HTTP mode, heartbeats are sent via the engine API
	fmt.Printf("Activity heartbeat: %v\n", details)
}

// GetInfo returns the current activity context.
func (a *Activity) GetInfo() (*ActivityContext, error) {
	return nil, fmt.Errorf("use ActivityContext passed to activity function instead")
}

// GetActivityInfo returns activity information from the given context.
// This is the migration-compatible replacement for activity.GetInfo(ctx).
func GetActivityInfo(ctx interface{}) *ActivityContext {
	if actCtx, ok := ctx.(*ActivityContext); ok {
		return actCtx
	}
	// Also check if the ActivityContext is stored in a context.Context value.
	// This is needed when callRawActivity passes context.Background() with the
	// ActivityContext stored as a value (for functions with context.Context parameter).
	if goCtx, ok := ctx.(context.Context); ok {
		if actCtx, ok := goCtx.Value(activityContextKey{}).(*ActivityContext); ok {
			return actCtx
		}
	}
	return &ActivityContext{}
}

// WithActivityContext returns a new context.Context with the ActivityContext stored
// as a value. This allows activity.GetInfo(ctx) to retrieve the activity info.
func WithActivityContext(ctx context.Context, actCtx *ActivityContext) context.Context {
	return context.WithValue(ctx, activityContextKey{}, actCtx)
}

// ActivityHeartbeat records a heartbeat for the current activity.
// This is the migration-compatible replacement for activity.RecordHeartbeat(ctx, ...).
func ActivityHeartbeat(ctx interface{}, details ...interface{}) {
	// Heartbeat is recorded via the engine API; this is a no-op stub.
}
