package velocity

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"reflect"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/contrib/sysinfo"
	"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/autoapply"
	commonpb "go.temporal.io/api/common/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// ─── Global Activity Registry (raw functions with arbitrary signatures) ────────
// Activities registered via the compat worker may have arbitrary signatures
// (e.g., func(context.Context, *SomeType) error). We store them here and use
// reflection to invoke them with proper type conversion.
var (
	globalActivityRegistry   = make(map[string]interface{})
	globalActivityRegistryMu sync.RWMutex
)

// ─── Worker Compatibility Layer ─────────────────────────────────────────────────
// These types provide Temporal SDK worker API compatibility so that migrated
// code using sdkworker.New(), sdkworker.Options, etc. compiles and runs.

// Worker is the interface returned by New(). It matches the Temporal worker.Worker
// interface so migrated harness code compiles without changes.
type Worker interface {
	Run(stopCh <-chan any) error
	Stop()
	RegisterWorkflow(wf interface{})
	RegisterWorkflowWithOptions(wf interface{}, options RegisterWorkflowOptions)
	RegisterActivity(act interface{})
	RegisterActivityWithOptions(act interface{}, options RegisterActivityOptions)
	RegisterNexusService(svc interface{})
}

// RegisterWorkflowOptions contains options for registering a workflow with a worker.
type RegisterWorkflowOptions struct {
	Name                          string
	DisableAlreadyRegisteredCheck bool
	VersioningBehavior            VersioningBehavior
}

// RegisterOptions is an alias for RegisterWorkflowOptions for Temporal compatibility.
type RegisterOptions = RegisterWorkflowOptions

// RegisterActivityOptions contains options for registering an activity with a worker.
type RegisterActivityOptions struct {
	Name string
}

// Options contains configuration for creating a Worker.
type Options struct {
	// BuildID is the build identifier for worker versioning.
	BuildID string
	// UseBuildIDForVersioning enables build-id based versioning.
	UseBuildIDForVersioning bool
	// DeploymentOptions configures worker deployment versioning.
	DeploymentOptions DeploymentOptions
	// MaxConcurrentActivityExecutionSize limits concurrent activity execution.
	MaxConcurrentActivityExecutionSize int
	// MaxConcurrentWorkflowTaskExecutionSize limits concurrent workflow task execution.
	MaxConcurrentWorkflowTaskExecutionSize int
	// MaxConcurrentLocalActivityExecutionSize limits concurrent local activity execution.
	MaxConcurrentLocalActivityExecutionSize int
	// MaxConcurrentActivityTaskPollers is the max number of activity task pollers.
	MaxConcurrentActivityTaskPollers int
	// MaxConcurrentWorkflowTaskPollers is the max number of workflow task pollers.
	MaxConcurrentWorkflowTaskPollers int
	// WorkerActivitiesPerSecond limits the global activities per second.
	WorkerActivitiesPerSecond float64
	// ActivityTaskPollerBehavior controls activity task polling behavior.
	ActivityTaskPollerBehavior PollerBehavior
	// WorkflowTaskPollerBehavior controls workflow task polling behavior.
	WorkflowTaskPollerBehavior PollerBehavior
	// Tuner is the worker tuner for dynamic resource-based tuning.
	Tuner WorkerTuner
}

// DeploymentOptions configures worker deployment versioning.
type DeploymentOptions struct {
	UseVersioning             bool
	Version                   WorkerDeploymentVersion
	DefaultVersioningBehavior VersioningBehavior
}

// VersioningBehavior controls how a worker deployment is versioned.
type VersioningBehavior int

const (
	// VersioningBehaviorUnspecified is the default unspecified behavior.
	VersioningBehaviorUnspecified VersioningBehavior = iota
	// VersioningBehaviorPinned pins the worker to a specific deployment.
	VersioningBehaviorPinned
	// VersioningBehaviorAutoUpgrade allows automatic deployment upgrades.
	VersioningBehaviorAutoUpgrade
)

// WorkerDeploymentVersion identifies a specific worker deployment.
type WorkerDeploymentVersion struct {
	DeploymentName string
	BuildID        string
}

// ─── Poller Behavior ─────────────────────────────────────────────────────────────

// PollerBehavior controls how pollers scale.
type PollerBehavior interface {
	isPollerBehavior()
}

// PollerBehaviorAutoscalingOptions configures autoscaling poller behavior.
type PollerBehaviorAutoscalingOptions struct {
	InitialNumberOfPollers int
	MaximumNumberOfPollers int
}

type pollerBehaviorAutoscaling struct {
	opts PollerBehaviorAutoscalingOptions
}

func (pollerBehaviorAutoscaling) isPollerBehavior() {}

// NewPollerBehaviorAutoscaling creates an autoscaling poller behavior.
func NewPollerBehaviorAutoscaling(opts PollerBehaviorAutoscalingOptions) PollerBehavior {
	return pollerBehaviorAutoscaling{opts: opts}
}

// PollerBehaviorSimpleMaximumOptions configures simple maximum poller behavior.
type PollerBehaviorSimpleMaximumOptions struct {
	MaximumNumberOfPollers int
}

type pollerBehaviorSimpleMaximum struct {
	opts PollerBehaviorSimpleMaximumOptions
}

func (pollerBehaviorSimpleMaximum) isPollerBehavior() {}

// NewPollerBehaviorSimpleMaximum creates a simple maximum poller behavior.
func NewPollerBehaviorSimpleMaximum(opts PollerBehaviorSimpleMaximumOptions) PollerBehavior {
	return pollerBehaviorSimpleMaximum{opts: opts}
}

// ─── Worker Tuner ────────────────────────────────────────────────────────────────

// WorkerTuner provides dynamic tuning of worker concurrency.
type WorkerTuner interface {
	isWorkerTuner()
}

// ResourceBasedTunerOptions configures a resource-based worker tuner.
type ResourceBasedTunerOptions struct {
	TargetMem    float64
	TargetCpu    float64
	InfoSupplier func() (memTotal uint64, cpuCount int, err error)
}

type resourceBasedTuner struct {
	opts ResourceBasedTunerOptions
}

func (resourceBasedTuner) isWorkerTuner() {}

// NewResourceBasedTuner creates a resource-based worker tuner.
func NewResourceBasedTuner(opts ResourceBasedTunerOptions) (WorkerTuner, error) {
	return resourceBasedTuner{opts: opts}, nil
}

// SetStickyWorkflowCacheSize sets the size of the sticky workflow cache.
func SetStickyWorkflowCacheSize(size int) {
	// Stored for use during worker creation; no-op at package level for now.
	stickyCacheSize = size
}

var stickyCacheSize int

// ─── compatWorker (default Worker implementation) ────────────────────────────────

type compatWorker struct {
	taskQueue string
	opts      Options
	stopCh    chan struct{}
	stopped   bool
	mu        sync.Mutex

	// Registered workflows and activities
	workflows  map[string]interface{}
	activities map[string]interface{}

	// Client for creating real worker
	client interface{}
}

// New creates a new Worker that connects to the server using the given client.
// This matches the Temporal worker.New signature for migration compatibility.
func New(client interface{}, taskQueue string, opts Options) Worker {
	w := &compatWorker{
		taskQueue:  taskQueue,
		opts:       opts,
		stopCh:     make(chan struct{}),
		workflows:  make(map[string]interface{}),
		activities: make(map[string]interface{}),
		client:     client,
	}
	return w
}

// Run starts the worker and blocks until stopCh is closed or Stop() is called.
func (w *compatWorker) Run(stopCh <-chan any) error {
	// Create a goroutine that forwards the stop signal
	done := make(chan struct{})
	go func() {
		select {
		case <-stopCh:
			w.Stop()
		case <-done:
		}
	}()
	defer close(done)

	// Register all workflows and activities globally
	for name, wf := range w.workflows {
		if fn, ok := wf.(WorkflowFunction); ok {
			RegisterWorkflow(name, fn)
		} else if fn, ok := wf.(func(WorkflowContext, interface{}) (interface{}, error)); ok {
			RegisterWorkflow(name, fn)
		}
	}
	for name, act := range w.activities {
		// Store in global raw activity registry for reflection-based dispatch
		registerActivityGlobal(name, act)
	}

	// Extract connection from client and create a real workerNode
	conn := extractConnection(w.client)
	if conn == nil {
		log.Printf("WARNING: Could not extract connection from client, worker will idle")
		<-w.stopCh
		return nil
	}

	hostname, _ := os.Hostname()
	identity := fmt.Sprintf("compat-worker-%s@%s", w.opts.BuildID, hostname)

	node := &workerNode{
		conn:            conn,
		namespace:       "default",
		taskQueue:       w.taskQueue,
		buildID:         w.opts.BuildID,
		identity:        identity,
		stopCh:          make(chan struct{}),
		executions:      make(map[string]*workflowExecution),
		activityResults: make(map[string]chan activityResult),
	}

	// Forward stop signal to node
	go func() {
		<-w.stopCh
		node.Stop()
	}()

	return node.Run()
}

// extractConnection tries to extract a *Connection from various client types.
func extractConnection(client interface{}) *Connection {
	// Try client.velocityClient -> inner *velocity.Client -> conn *Connection
	type innerClienter interface {
		InnerClient() interface{ Connection() *Connection }
	}
	if ic, ok := client.(interface{ InnerClient() interface{ Connection() *Connection } }); ok {
		return ic.InnerClient().Connection()
	}
	// Try *velocity.Client directly
	if c, ok := client.(*Client); ok {
		return c.Connection()
	}
	// Try via client package's velocityClient using interface
	type connectionProvider interface {
		Connection() *Connection
	}
	if cp, ok := client.(connectionProvider); ok {
		return cp.Connection()
	}
	// Try InnerClient returning *Client
	type innerProvider interface {
		InnerClient() *Client
	}
	if ip, ok := client.(innerProvider); ok {
		return ip.InnerClient().Connection()
	}
	return nil
}

// Stop signals the worker to stop.
func (w *compatWorker) Stop() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.stopped {
		w.stopped = true
		close(w.stopCh)
	}
}

// RegisterWorkflow registers a workflow function with the worker.
func (w *compatWorker) RegisterWorkflow(wf interface{}) {
	// Store for dispatch; actual registration uses the function's type name.
	w.workflows[fmt.Sprintf("%T", wf)] = wf
}

// RegisterWorkflowWithOptions registers a workflow function with a specific name.
func (w *compatWorker) RegisterWorkflowWithOptions(wf interface{}, options RegisterWorkflowOptions) {
	name := options.Name
	if name == "" {
		name = fmt.Sprintf("%T", wf)
	}
	w.workflows[name] = wf
	
	// Also register in the global workflow registry if possible
	if fn, ok := wf.(WorkflowFunction); ok {
		RegisterWorkflow(name, fn)
	} else if fn, ok := wf.(func(WorkflowContext, interface{}) (interface{}, error)); ok {
		RegisterWorkflow(name, fn)
	}
	// For functions with different signatures (e.g., kitchen sink),
	// register via autoapply as a WorkflowHandler
	if _, ok := wf.(WorkflowFunction); !ok {
		if _, ok := wf.(func(WorkflowContext, interface{}) (interface{}, error)); !ok {
			// Wrap as autoapply handler
			wrappedWf := wf
			autoapply.RegisterWorkflow(name, func() autoapply.WorkflowHandler {
				return &wrappedWorkflowHandler{fn: wrappedWf}
			})
		}
	}
}

// wrappedWorkflowHandler wraps an arbitrary workflow function as an autoapply.WorkflowHandler
type wrappedWorkflowHandler struct {
	fn interface{}
}

func (h *wrappedWorkflowHandler) Run(ctx interface{}, input interface{}) (interface{}, error) {
	fnVal := reflect.ValueOf(h.fn)
	fnType := fnVal.Type()
	log.Printf("[DEBUG] wrappedWorkflowHandler.Run: fn type=%v, ctx type=%T, input type=%T", fnType, ctx, input)

	if fnType.Kind() != reflect.Func {
		return nil, fmt.Errorf("workflow function is not a function: %T", h.fn)
	}
	if fnType.NumIn() < 2 {
		return nil, fmt.Errorf("workflow function must take at least 2 args, got %d", fnType.NumIn())
	}

	// Build argument list
	args := make([]reflect.Value, fnType.NumIn())

	// First arg: context (velocity.Context)
	ctxType := fnType.In(0)
	if ctx == nil {
		// Create a default workflowContextImpl
		impl := &workflowContextImpl{}
		args[0] = reflect.ValueOf(impl)
	} else if reflect.TypeOf(ctx).AssignableTo(ctxType) {
		args[0] = reflect.ValueOf(ctx)
	} else {
		args[0] = reflect.ValueOf(ctx).Convert(ctxType)
	}

	// Second arg: unmarshal input to the expected type
	// Temporal passes workflow args as a JSON array; the first element is the primary input.
	paramType := fnType.In(1)
	if input == nil {
		args[1] = reflect.Zero(paramType)
	} else {
		// If paramType is a pointer, allocate the underlying type
		var paramVal reflect.Value
		if paramType.Kind() == reflect.Ptr {
			paramVal = reflect.New(paramType.Elem())
		} else {
			paramVal = reflect.New(paramType)
		}
		unmarshalInput := func(data []byte) error {
			// Check if it's a JSON array - if so, extract the first element
			trimmed := bytes.TrimLeft(data, " \t\r\n")
			if len(trimmed) > 0 && trimmed[0] == '[' {
				var arr []json.RawMessage
				if err := json.Unmarshal(data, &arr); err == nil && len(arr) > 0 {
					data = arr[0]
				}
			}
			// Check if data is a Temporal Payload protobuf (has "metadata" and "data" fields).
			// The Payload wraps the actual workflow input: metadata.encoding tells us the
			// format of the data field (e.g. "binary/protobuf" means base64-encoded binary protobuf).
			// Note: metadata values are []byte so they appear base64-encoded in JSON.
			// We try to parse as a Payload structure directly rather than using a substring
			// search, because the "data" field can be very large (pushing "metadata" beyond
			// any fixed window).
			trimmed = bytes.TrimLeft(data, " \t\r\n")
			log.Printf("[DEBUG] unmarshalInput: data starts with: %s", string(trimmed[:min(100, len(trimmed))]))
			{
				var payloadCheck struct {
					Metadata map[string]json.RawMessage `json:"metadata"`
					Data     string                     `json:"data"`
				}
				if err := json.Unmarshal(data, &payloadCheck); err == nil && payloadCheck.Metadata != nil && payloadCheck.Data != "" {
					log.Printf("[DEBUG] unmarshalInput: Payload structure detected, metadata keys: %v", func() []string {
						keys := make([]string, 0, len(payloadCheck.Metadata))
						for k := range payloadCheck.Metadata {
							keys = append(keys, k)
						}
						return keys
					}())
					encoding := ""
					if encodingRaw, ok := payloadCheck.Metadata["encoding"]; ok {
						if json.Unmarshal(encodingRaw, &encoding) == nil {
							log.Printf("[DEBUG] unmarshalInput: raw encoding value: %q", encoding)
							// encoding may be base64-encoded (e.g. "YmluYXJ5L3Byb3RvYnVm" = "binary/protobuf")
							// or plain text depending on the serializer
							if decoded, err := base64.StdEncoding.DecodeString(encoding); err == nil {
								encoding = string(decoded)
								log.Printf("[DEBUG] unmarshalInput: decoded encoding: %q", encoding)
							}
						}
					}
					// Decode the base64 data field
					decodedData, decodeErr := base64.StdEncoding.DecodeString(payloadCheck.Data)
					if decodeErr != nil {
						log.Printf("[DEBUG] unmarshalInput: base64 decode failed: %v", decodeErr)
					} else if msg, ok := paramVal.Interface().(proto.Message); ok {
						// Check if the decoded data is itself a common.Payload proto (double-wrapped).
						// This happens when the PassThroughPayloadConverter wraps a Payload, and then
						// handleWorkflowResult re-wraps it again.
						var innerPayload commonpb.Payload
						innerErr := proto.Unmarshal(decodedData, &innerPayload)
						log.Printf("[DEBUG] unmarshalInput: double-wrap check: decoded len=%d, proto.Unmarshal err=%v, innerPayload.Data len=%d", len(decodedData), innerErr, len(innerPayload.GetData()))
						if innerErr == nil && innerPayload.GetData() != nil {
							log.Printf("[DEBUG] Detected double-wrapped Payload, extracting inner data")
							// Use the inner Payload's data and metadata
							decodedData = innerPayload.GetData()
							if innerEncoding, ok := innerPayload.GetMetadata()["encoding"]; ok {
								encoding = string(innerEncoding)
								log.Printf("[DEBUG] Inner Payload encoding: %q", encoding)
							}
						}
						switch encoding {
						case "binary/protobuf":
							log.Printf("[DEBUG] Detected Payload wrapper (binary/protobuf), unwrapping data field")
							if err := proto.Unmarshal(decodedData, msg); err != nil {
								return fmt.Errorf("failed to proto-unmarshal Payload data: %w", err)
							}
							log.Printf("[DEBUG] Successfully unwrapped Payload (binary/protobuf) into %T", msg)
							return nil
						default:
							// "json/protobuf", "", or unknown encoding: try protojson, then Go JSON conversion
							log.Printf("[DEBUG] Detected Payload wrapper (encoding=%q), unwrapping data field", encoding)
							if err := protojson.Unmarshal(decodedData, msg); err == nil {
								log.Printf("[DEBUG] Successfully unwrapped Payload (protojson) into %T", msg)
								return nil
							}
							// Fall back: convert Go-style JSON keys to proto-style (snake_case)
							log.Printf("[DEBUG] protojson failed, converting Go JSON to proto JSON")
							var raw interface{}
							if err := json.Unmarshal(decodedData, &raw); err != nil {
								return fmt.Errorf("failed to parse Payload data as JSON: %w", err)
							}
							converted := ConvertGoJSONToProtoJSON(raw, msg)
							convertedBytes, err := json.Marshal(converted)
							if err != nil {
								return fmt.Errorf("failed to re-marshal converted JSON: %w", err)
							}
							if err := protojson.Unmarshal(convertedBytes, msg); err != nil {
								return fmt.Errorf("failed to protojson-unmarshal converted Payload data: %w", err)
							}
							log.Printf("[DEBUG] Successfully unwrapped Payload (converted) into %T", msg)
							return nil
						}
					}
				}
			}
			// If the target type is a protobuf message, use protojson
			if msg, ok := paramVal.Interface().(proto.Message); ok {
				log.Printf("[DEBUG] Using protojson to unmarshal into %T", msg)
				log.Printf("[DEBUG] Input data (first 500 chars): %s", string(data[:min(500, len(data))]))
				if err := protojson.Unmarshal(data, msg); err != nil {
					log.Printf("[DEBUG] protojson error: %+v, trying Go JSON to proto JSON conversion", err)
					// Data may be in Go JSON format (PascalCase). Convert to proto JSON (snake_case).
					var raw interface{}
					if json.Unmarshal(data, &raw) == nil {
						converted := ConvertGoJSONToProtoJSON(raw, msg)
						if convertedBytes, cerr := json.Marshal(converted); cerr == nil {
							if err2 := protojson.Unmarshal(convertedBytes, msg); err2 == nil {
								log.Printf("[DEBUG] Successfully unmarshaled via Go JSON to proto JSON conversion")
								return nil
							} else {
								log.Printf("[DEBUG] Go JSON to proto JSON conversion also failed: %+v", err2)
							}
						}
					}
					return err
				}
				return nil
			}
			log.Printf("[DEBUG] Using standard json to unmarshal into %T", paramVal.Interface())
			return json.Unmarshal(data, paramVal.Interface())
		}
		switch v := input.(type) {
		case json.RawMessage:
			if err := unmarshalInput(v); err != nil {
				return nil, fmt.Errorf("failed to unmarshal workflow input: %w", err)
			}
		case *json.RawMessage:
			if err := unmarshalInput(*v); err != nil {
				return nil, fmt.Errorf("failed to unmarshal workflow input: %w", err)
			}
		case []byte:
			if err := unmarshalInput(v); err != nil {
				return nil, fmt.Errorf("failed to unmarshal workflow input: %w", err)
			}
		default:
			// Try direct assignment
			inputVal := reflect.ValueOf(input)
			if inputVal.Type().AssignableTo(paramType) {
				paramVal.Elem().Set(inputVal)
			} else if inputVal.Type().ConvertibleTo(paramType) {
				paramVal.Elem().Set(inputVal.Convert(paramType))
			} else {
				// Last resort: marshal and unmarshal via JSON
				data, err := json.Marshal(input)
				if err != nil {
					return nil, fmt.Errorf("failed to marshal input for conversion: %w", err)
				}
				if err := unmarshalInput(data); err != nil {
					return nil, fmt.Errorf("failed to unmarshal workflow input (type %v): %w", paramType, err)
				}
			}
		}
		// If paramType was a pointer, paramVal is already the right type
		if paramType.Kind() == reflect.Ptr {
			args[1] = paramVal
		} else {
			args[1] = paramVal.Elem()
		}
	}

	// Call the function
	var results []reflect.Value
	var callErr error
	func() {
		defer func() {
			if r := recover(); r != nil {
				log.Printf("[DEBUG] wrappedWorkflowHandler: workflow function panicked: %v", r)
				callErr = fmt.Errorf("workflow panicked: %v", r)
			}
		}()
		results = fnVal.Call(args)
	}()
	if callErr != nil {
		return nil, callErr
	}

	// Extract return values
	var result interface{}
	var err error
	if len(results) > 0 && !results[0].IsNil() {
		result = results[0].Interface()
	}
	if len(results) > 1 {
		if e, ok := results[1].Interface().(error); ok {
			err = e
		}
	}
	log.Printf("[DEBUG] wrappedWorkflowHandler: function returned, result=%v, err=%v", result, err)
	return result, err
}

// RegisterActivity registers an activity function or struct with the worker.
func (w *compatWorker) RegisterActivity(act interface{}) {
	w.activities[fmt.Sprintf("%T", act)] = act
	// Also register globally
	registerActivityGlobal(fmt.Sprintf("%T", act), act)
}

// RegisterActivityWithOptions registers an activity with a specific name.
func (w *compatWorker) RegisterActivityWithOptions(act interface{}, options RegisterActivityOptions) {
	name := options.Name
	if name == "" {
		name = fmt.Sprintf("%T", act)
	}
	w.activities[name] = act
	// Also register globally
	registerActivityGlobal(name, act)
}

// registerActivityGlobal registers an activity in the global activity registry
// so it can be found by the workflow context.
func registerActivityGlobal(name string, act interface{}) {
	globalActivityRegistryMu.Lock()
	defer globalActivityRegistryMu.Unlock()
	globalActivityRegistry[name] = act
}

// RegisterNexusService registers a Nexus service with the worker.
func (w *compatWorker) RegisterNexusService(svc interface{}) {
	// Nexus service registration stored for dispatch.
}

// Ensure sysinfo import is used (referenced by profiles.go via ResourceBasedTunerOptions.InfoSupplier)
var _ = sysinfo.SysInfoProvider

// ConvertGoJSONToProtoJSON converts Go-style JSON (PascalCase keys, oneof wrappers,
// well-known types like Duration) to proto-compatible JSON using proto message descriptors.
// This is necessary because Go's json.Marshal on protobuf messages uses Go struct field
// names (PascalCase) while protojson expects proto field names (camelCase/snake_case).
func ConvertGoJSONToProtoJSON(raw interface{}, target proto.Message) interface{} {
	return convertWithDescriptor(raw, target.ProtoReflect().Descriptor())
}

// convertWithDescriptor recursively converts Go JSON values to proto JSON format,
// using the proto message descriptor to resolve field names, oneof wrappers,
// well-known types, and nested messages at each level.
func convertWithDescriptor(val interface{}, desc protoreflect.MessageDescriptor) interface{} {
	switch v := val.(type) {
	case map[string]interface{}:
		// Check well-known types first (Duration, Timestamp, Empty)
		if converted, ok := convertWKT(v, desc); ok {
			return converted
		}
		result := make(map[string]interface{})
		if desc != nil {
			log.Printf("[DEBUG] convertWithDescriptor: processing map with desc=%s, keys=%v", desc.FullName(), func() []string {
				keys := make([]string, 0, len(v))
				for k := range v {
					keys = append(keys, k)
				}
				return keys
			}())
		}
		for key, value := range v {
			fd := findFieldByGoName(desc, key)
			if fd != nil {
				// Regular field found - process normally
				processField(fd, value, result)
				continue
			}
			// Check if this key matches a oneof group name (e.g., "Variant" for Action.variant)
			if od := findOneofByGoName(desc, key); od != nil {
				// Oneof group: value is {"WrapperType": actualValue}
				if innerMap, ok := value.(map[string]interface{}); ok {
					for wrapperKey, wrapperValue := range innerMap {
						caseFd := findOneofCaseByWrapperName(od, wrapperKey)
						if caseFd != nil {
							processField(caseFd, wrapperValue, result)
						} else {
							log.Printf("[DEBUG] convertWithDescriptor: no oneof case found for wrapper key %q in oneof %q", wrapperKey, key)
						}
					}
				}
				continue
			}
			// Field not found - try camelCase as fallback
			log.Printf("[DEBUG] convertWithDescriptor: key %q not found in desc=%s, falling back to camelCase", key, desc.FullName())
			result[toCamelCase(key)] = value
		}
		return result
	case []interface{}:
		result := make([]interface{}, len(v))
		for i, item := range v {
			if desc != nil {
				result[i] = convertWithDescriptor(item, desc)
			} else {
				result[i] = item
			}
		}
		return result
	default:
		return val
	}
}

// findFieldByGoName finds a proto field descriptor by its Go JSON name.
// Go's json.Marshal on protobuf messages uses the json struct tag which is typically
// the proto field name (snake_case), but for oneof wrapper fields it uses the
// Go struct field name (PascalCase) since oneof fields have no json tag.
func findFieldByGoName(desc protoreflect.MessageDescriptor, goName string) protoreflect.FieldDescriptor {
	if desc == nil {
		return nil
	}
	for i := 0; i < desc.Fields().Len(); i++ {
		fd := desc.Fields().Get(i)
		// Check the proto field name (snake_case) - this is what json tags use
		if string(fd.Name()) == goName {
			return fd
		}
		// Check the Go struct field name (PascalCase derived from proto field name)
		if snakeToPascal(string(fd.Name())) == goName {
			return fd
		}
		// Also check the JSON name (camelCase) as a fallback
		if fd.JSONName() == goName {
			return fd
		}
	}
	return nil
}

// findOneofByGoName finds a oneof descriptor by its Go name.
// For example, "Variant" matches the "variant" oneof group.
func findOneofByGoName(desc protoreflect.MessageDescriptor, goName string) protoreflect.OneofDescriptor {
	if desc == nil {
		return nil
	}
	for i := 0; i < desc.Oneofs().Len(); i++ {
		od := desc.Oneofs().Get(i)
		if od.IsSynthetic() {
			continue // skip synthetic oneofs (proto3 optional)
		}
		// Check the proto oneof name directly
		if string(od.Name()) == goName {
			return od
		}
		// Check PascalCase version
		if snakeToPascal(string(od.Name())) == goName {
			return od
		}
	}
	return nil
}

// findOneofCaseByWrapperName finds the oneof case field matching a Go wrapper type short name.
// For example, for the "variant" oneof in Action, "Timer" matches the "timer" field
// (whose wrapper type is Action_Timer).
func findOneofCaseByWrapperName(od protoreflect.OneofDescriptor, wrapperName string) protoreflect.FieldDescriptor {
	for i := 0; i < od.Fields().Len(); i++ {
		fd := od.Fields().Get(i)
		// The Go wrapper type short name is the PascalCase of the proto field name
		if snakeToPascal(string(fd.Name())) == wrapperName {
			return fd
		}
	}
	return nil
}

// processField handles a found proto field: converts the value according to the field type
// and stores it in the result map under the proto JSON name.
func processField(fd protoreflect.FieldDescriptor, value interface{}, result map[string]interface{}) {
	protoName := fd.JSONName()
	if fd.IsMap() {
		// Map field
		if mapVal, ok := value.(map[string]interface{}); ok {
			convertedMap := make(map[string]interface{})
			valueDesc := fd.MapValue()
			for mk, mv := range mapVal {
				if valueDesc.Kind() == protoreflect.MessageKind || valueDesc.Kind() == protoreflect.GroupKind {
					convertedMap[mk] = convertWithDescriptor(mv, valueDesc.Message())
				} else {
					convertedMap[mk] = mv
				}
			}
			result[protoName] = convertedMap
		} else {
			result[protoName] = value
		}
	} else if fd.IsList() {
		// Repeated field
		if arr, ok := value.([]interface{}); ok {
			convertedArr := make([]interface{}, len(arr))
			for i, item := range arr {
				if fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind {
					convertedArr[i] = convertWithDescriptor(item, fd.Message())
				} else {
					convertedArr[i] = item
				}
			}
			result[protoName] = convertedArr
		} else {
			result[protoName] = value
		}
	} else if fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind {
		// Nested message field
		result[protoName] = convertWithDescriptor(value, fd.Message())
	} else {
		// Scalar field
		result[protoName] = value
	}
}

func snakeToPascal(s string) string {
	parts := strings.Split(s, "_")
	for i, p := range parts {
		if len(p) > 0 {
			parts[i] = strings.ToUpper(p[:1]) + p[1:]
		}
	}
	return strings.Join(parts, "")
}

// convertWKT converts protobuf well-known types from Go JSON format to protojson format.
func convertWKT(m map[string]interface{}, desc protoreflect.MessageDescriptor) (interface{}, bool) {
	if desc == nil {
		return nil, false
	}
	fullName := string(desc.FullName())
	switch fullName {
	case "google.protobuf.Duration":
		// {"seconds": N, "nanos": N} -> "Ns" or "N.NNNNNNNNNs"
		if secs, hasSeconds := m["seconds"]; hasSeconds {
			s := toInt64(secs)
			n := toInt64(m["nanos"])
			if n > 0 {
				return fmt.Sprintf("%d.%09ds", s, n), true
			}
			return fmt.Sprintf("%ds", s), true
		}
	case "google.protobuf.Timestamp":
		// {"seconds": N, "nanos": N} -> RFC3339 string
		if secs, hasSeconds := m["seconds"]; hasSeconds {
			s := toInt64(secs)
			n := toInt64(m["nanos"])
			t := time.Unix(s, n).UTC()
			return t.Format(time.RFC3339Nano), true
		}
	case "google.protobuf.Empty":
		// {} -> {}
		return map[string]interface{}{}, true
	case "google.protobuf.Struct":
		// Leave as-is (already JSON-compatible)
		return nil, false
	}
	return nil, false
}

func toInt64(v interface{}) int64 {
	switch n := v.(type) {
	case float64:
		return int64(n)
	case int64:
		return n
	case json.Number:
		i, _ := n.Int64()
		return i
	default:
		return 0
	}
}

// toCamelCase converts a PascalCase string to camelCase.
func toCamelCase(s string) string {
	if len(s) == 0 {
		return s
	}
	runes := []rune(s)
	i := 0
	for i < len(runes) && unicode.IsUpper(runes[i]) {
		i++
	}
	if i == 0 {
		return s
	}
	if i == 1 {
		return string(unicode.ToLower(runes[0])) + string(runes[1:])
	}
	if i == len(runes) {
		return strings.ToLower(s)
	}
	return strings.ToLower(string(runes[:i-1])) + string(runes[i-1:])
}
