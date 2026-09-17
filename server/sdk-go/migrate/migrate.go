// Package migrate provides migration tooling for converting Temporal, Restate,
// and DBOS workflows to Velocity Go SDK workflows.
//
// Usage:
//
//	go run sdk/go/migrate/main.go --src ./my_project --from temporal --to velocity
//	go run sdk/go/migrate/main.go --src ./workflows --from auto --to velocity
//	go run sdk/go/migrate/main.go --detect ./my_project
package migrate

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// ─── Pattern Definition ──────────────────────────────────────────────────────

// MigrationPattern defines a source pattern and its Velocity replacement.
type MigrationPattern struct {
	Name            string
	SourcePattern   *regexp.Regexp
	TargetTemplate  string
	SourceFramework string // "temporal", "restate", "dbos", or "any"
}

// ─── Temporal → Velocity Patterns ────────────────────────────────────────────

var TemporalPatterns = []*MigrationPattern{


	// ─── protojson → encoding/json ───────────────────────────────────────────────
	{
		Name:           "temporal-protojson-import",
		SourcePattern:  regexp.MustCompile(`"google\.golang\.org/protobuf/encoding/protojson"`),
		TargetTemplate: `"google.golang.org/protobuf/encoding/protojson"`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-protojson-marshal",
		SourcePattern:  regexp.MustCompile(`protojson\.Marshal\b`),
		TargetTemplate: `protojson.Marshal`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-protojson-unmarshal",
		SourcePattern:  regexp.MustCompile(`protojson\.Unmarshal\b`),
		TargetTemplate: `protojson.Unmarshal`,
		SourceFramework: "temporal",
	},

	// ─── gRPC shim conversions ─────────────────────────────────────────────────────
	// Convert gRPC utility imports to Velocity SDK shims that provide the same API.
	// The shim packages handle error codes, status, credentials, and metadata.
	{
		Name:           "temporal-grpc-codes-import",
		SourcePattern:  regexp.MustCompile(`"google\.golang\.org/grpc/codes"`),
		TargetTemplate: `"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/grpc/codes"`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-grpc-status-import",
		SourcePattern:  regexp.MustCompile(`"google\.golang\.org/grpc/status"`),
		TargetTemplate: `"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/grpc/status"`,
		SourceFramework: "temporal",
	},
	// NOTE: google.golang.org/grpc/credentials/insecure is NOT converted because
	// it's used with grpc.WithTransportCredentials() which requires the real gRPC type.
	// Files using insecure also use grpc.NewClient/WithTransportCredentials, so they
	// keep the real gRPC imports.
	{
		Name:           "temporal-grpc-metadata-import",
		SourcePattern:  regexp.MustCompile(`"google\.golang\.org/grpc/metadata"`),
		TargetTemplate: `"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/grpc/metadata"`,
		SourceFramework: "temporal",
	},

	// ─── SDK Import replacements ──────────────────────────────────────────────────
	{
		Name:           "temporal-import-workflow",
		SourcePattern:  regexp.MustCompile(`"go\.temporal\.io/sdk/workflow"`),
		TargetTemplate: `"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/workflow"`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-import-activity",
		SourcePattern:  regexp.MustCompile(`"go\.temporal\.io/sdk/activity"`),
		TargetTemplate: `"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/activity"`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-import-client",
		SourcePattern:  regexp.MustCompile(`"go\.temporal\.io/sdk/client"`),
		TargetTemplate: `"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/client"`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-import-worker",
		SourcePattern:  regexp.MustCompile(`"go\.temporal\.io/sdk/worker"`),
		TargetTemplate: `"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go"`,
		SourceFramework: "temporal",
	},
	// Function signature replacements
	{
		Name:           "temporal-workflow-func",
		SourcePattern:  regexp.MustCompile(`func\s+(\w+)\s*\(ctx\s+workflow\.Context\)`),
		TargetTemplate: `func $1(ctx workflow.Context)`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-activity-func",
		SourcePattern:  regexp.MustCompile(`func\s+(\w+)\s*\(ctx\s+activity\.Context`),
		TargetTemplate: `func $1(ctx *activity.Context`,
		SourceFramework: "temporal",
	},
	// Method call replacements
	{
		Name:           "temporal-execute-activity",
		SourcePattern:  regexp.MustCompile(`workflow\.ExecuteActivity\s*\(\s*ctx\s*,\s*(\w+)`),
		TargetTemplate: `ctx.ExecuteActivity($1`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-sleep",
		SourcePattern:  regexp.MustCompile(`workflow\.Sleep\s*\(\s*ctx\s*,`),
		TargetTemplate: `ctx.Sleep(`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-get-signal",
		SourcePattern:  regexp.MustCompile(`workflow\.GetSignalChannel\s*\(\s*ctx\s*,\s*(?:"([^"]+)"|'([^']+)'|(\w+))\s*\)`),
		TargetTemplate: `ctx.GetSignalChannel("$1$2$3")`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-new-client",
		SourcePattern:  regexp.MustCompile(`client\.Dial\s*\(`),
		TargetTemplate: `client.New(`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-new-worker",
		SourcePattern:  regexp.MustCompile(`worker\.New\s*\(\s*c\s*,`),
		TargetTemplate: `velocity.NewWorker(`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-register-workflow",
		SourcePattern:  regexp.MustCompile(`w\.RegisterWorkflow\s*\(`),
		TargetTemplate: `w.RegisterWorkflow(`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-register-activity",
		SourcePattern:  regexp.MustCompile(`w\.RegisterActivity\s*\(`),
		TargetTemplate: `w.RegisterActivity(`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-start-workflow",
		SourcePattern:  regexp.MustCompile(`c\.ExecuteWorkflow\s*\(\s*ctx\s*,`),
		TargetTemplate: `client.ExecuteWorkflow(ctx,`,
		SourceFramework: "temporal",
	},
	// Search attributes
	{
		Name:           "temporal-search-attributes",
		SourcePattern:  regexp.MustCompile(`workflow\.GetSearchAttributes\s*\(`),
		TargetTemplate: `ctx.GetSearchAttributes(`,
		SourceFramework: "temporal",
	},
	// Memo
	{
		Name:           "temporal-memo",
		SourcePattern:  regexp.MustCompile(`workflow\.GetMemo\s*\(`),
		TargetTemplate: `ctx.GetMemo(`,
		SourceFramework: "temporal",
	},
	// Update handler
	{
		Name:           "temporal-update-handler",
		SourcePattern:  regexp.MustCompile(`workflow\.SetUpdateHandler\s*\(`),
		TargetTemplate: `ctx.SetUpdateHandler(`,
		SourceFramework: "temporal",
	},
	// Continue-as-new
	{
		Name:           "temporal-continue-as-new",
		SourcePattern:  regexp.MustCompile(`workflow\.ContinueAsNew\s*\(`),
		TargetTemplate: `ctx.ContinueAsNew(`,
		SourceFramework: "temporal",
	},
	// ─── Child Workflow Patterns ─────────────────────────────────────────────
	{
		Name:           "temporal-execute-child-workflow",
		SourcePattern:  regexp.MustCompile(`workflow\.ExecuteChildWorkflow\s*\(\s*ctx\s*,`),
		TargetTemplate: `ctx.ExecuteChildWorkflow(`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-with-child-options",
		SourcePattern:  regexp.MustCompile(`workflow\.WithChildOptions\s*\(\s*ctx\s*,`),
		TargetTemplate: `ctx.WithChildOptions(`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-child-workflow-future",
		SourcePattern:  regexp.MustCompile(`workflow\.ChildWorkflowFuture`),
		TargetTemplate: `velocity.ChildWorkflowFuture`,
		SourceFramework: "temporal",
	},
	// ─── Activity Options Patterns ───────────────────────────────────────────
	{
		Name:           "temporal-with-activity-options",
		SourcePattern:  regexp.MustCompile(`workflow\.WithActivityOptions\s*\(\s*ctx\s*,`),
		TargetTemplate: `ctx.WithActivityOptions(`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-activity-options",
		SourcePattern:  regexp.MustCompile(`workflow\.ActivityOptions\{`),
		TargetTemplate: `velocity.ActivityOptions{`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-execute-local-activity",
		SourcePattern:  regexp.MustCompile(`workflow\.ExecuteLocalActivity\s*\(\s*ctx\s*,`),
		TargetTemplate: `ctx.ExecuteLocalActivity(`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-with-local-activity-options",
		SourcePattern:  regexp.MustCompile(`workflow\.WithLocalActivityOptions\s*\(\s*ctx\s*,`),
		TargetTemplate: `ctx.WithLocalActivityOptions(`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-local-activity-options",
		SourcePattern:  regexp.MustCompile(`workflow\.LocalActivityOptions\{`),
		TargetTemplate: `velocity.LocalActivityOptions{`,
		SourceFramework: "temporal",
	},
	// ─── Coroutine & Concurrency Patterns ────────────────────────────────────
	{
		Name:           "temporal-workflow-go",
		SourcePattern:  regexp.MustCompile(`workflow\.Go\s*\(\s*ctx\s*,`),
		TargetTemplate: `ctx.Go(`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-workflow-await",
		SourcePattern:  regexp.MustCompile(`workflow\.Await\s*\(\s*ctx\s*,`),
		TargetTemplate: `ctx.Await(`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-workflow-await-with-timeout",
		SourcePattern:  regexp.MustCompile(`workflow\.AwaitWithTimeout\s*\(\s*ctx\s*,`),
		TargetTemplate: `ctx.AwaitWithTimeout(`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-new-future",
		SourcePattern:  regexp.MustCompile(`workflow\.NewFuture\s*\(\s*ctx\s*\)`),
		TargetTemplate: `ctx.NewFuture()`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-new-channel",
		SourcePattern:  regexp.MustCompile(`workflow\.NewChannel\s*\(\s*ctx\s*\)`),
		TargetTemplate: `ctx.NewChannel()`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-workflow-future",
		SourcePattern:  regexp.MustCompile(`workflow\.Future`),
		TargetTemplate: `velocity.Future`,
		SourceFramework: "temporal",
	},
	// ─── Relay/Nexus Operation Patterns ──────────────────────────────────────
	{
		Name:           "temporal-new-nexus-client",
		SourcePattern:  regexp.MustCompile(`workflow\.NewNexusClient\s*\(`),
		TargetTemplate: `ctx.NewRelayClient(`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-nexus-operation-future",
		SourcePattern:  regexp.MustCompile(`workflow\.NexusOperationFuture`),
		TargetTemplate: `velocity.RelayOperationFuture`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-nexus-execute-operation",
		SourcePattern:  regexp.MustCompile(`client\.ExecuteOperation\s*\(`),
		TargetTemplate: `relayClient.Execute(`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-nexus-operation-options",
		SourcePattern:  regexp.MustCompile(`workflow\.NexusOperationOptions\{`),
		TargetTemplate: `velocity.RelayOperationOptions{`,
		SourceFramework: "temporal",
	},
	// ─── Activity Context Patterns ───────────────────────────────────────────
	// NOTE: activity.GetInfo, activity.Heartbeat etc. are kept as activity.X since
	// the velocity SDK now provides an activity sub-package with these functions.
	// Only the activity.Context type needs adjustment (pointer vs interface).
	{
		Name:           "temporal-activity-context-type",
		SourcePattern:  regexp.MustCompile(`\bactivity\.Context\b`),
		TargetTemplate: `*activity.Context`,
		SourceFramework: "temporal",
	},
	// ─── Protobuf Type Conversion Patterns ─────────────────────────────────────
	// (FairnessWeight is now float32 in protobuf, handled by temporal-fairness-weight-float32 pattern)
	// ─── Workflow Context Patterns ───────────────────────────────────────────
	{
		Name:           "temporal-workflow-get-info",
		SourcePattern:  regexp.MustCompile(`workflow\.GetInfo\s*\(\s*ctx\s*\)`),
		TargetTemplate: `ctx.GetWorkflowInfo()`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-workflow-get-logger",
		SourcePattern:  regexp.MustCompile(`workflow\.GetLogger\s*\(\s*ctx\s*\)`),
		TargetTemplate: `ctx.Logger()`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-workflow-with-cancel",
		SourcePattern:  regexp.MustCompile(`workflow\.WithCancel\s*\(\s*ctx\s*\)`),
		TargetTemplate: `ctx.WithCancel()`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-signal-external-workflow",
		SourcePattern:  regexp.MustCompile(`workflow\.SignalExternalWorkflow\s*\(\s*ctx\s*,`),
		TargetTemplate: `ctx.SignalExternalWorkflow(`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-workflow-get-version",
		SourcePattern:  regexp.MustCompile(`workflow\.GetVersion\s*\(\s*ctx\s*,`),
		TargetTemplate: `ctx.GetVersion(`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-upsert-search-attributes",
		SourcePattern:  regexp.MustCompile(`workflow\.UpsertSearchAttributes\s*\(\s*ctx\s*,`),
		TargetTemplate: `ctx.UpsertSearchAttributes(`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-upsert-memo",
		SourcePattern:  regexp.MustCompile(`workflow\.UpsertMemo\s*\(\s*ctx\s*,`),
		TargetTemplate: `ctx.UpsertMemo(`,
		SourceFramework: "temporal",
	},
	// ─── Error Handling Patterns ─────────────────────────────────────────────
	{
		Name:           "temporal-new-application-error",
		SourcePattern:  regexp.MustCompile(`temporal\.NewApplicationError\s*\(`),
		TargetTemplate: `velocity.NewApplicationError(`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-canceled-error",
		SourcePattern:  regexp.MustCompile(`temporal\.CanceledError`),
		TargetTemplate: `velocity.CanceledError`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-import-temporal-package",
		SourcePattern:  regexp.MustCompile(`"go\.temporal\.io/sdk/temporal"`),
		TargetTemplate: `velocity "github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go"`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-import-nexus-package",
		SourcePattern:  regexp.MustCompile(`"go\.temporal\.io/sdk/temporalnexus"`),
		TargetTemplate: `"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/relay"`,
		SourceFramework: "temporal",
	},
	// ─── API Protobuf Subpackage Imports ──────────────────────────────────────
	// NOTE: go.temporal.io/api/* imports are NOT migrated. They reference protobuf
	// types that require the full go.temporal.io/api dependency. The migrated project
	// keeps go.temporal.io/api in go.mod for these protobuf type references.
	// ─── SDK Utility Subpackage Imports ───────────────────────────────────────
	{
		Name:           "temporal-import-sdk-converter",
		SourcePattern:  regexp.MustCompile(`"go\.temporal\.io/sdk/converter"`),
		TargetTemplate: `"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/converter"`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-import-sdk-log",
		SourcePattern:  regexp.MustCompile(`"go\.temporal\.io/sdk/log"`),
		TargetTemplate: `"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/log"`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-import-sdk-testsuite",
		SourcePattern:  regexp.MustCompile(`"go\.temporal\.io/sdk/testsuite"`),
		TargetTemplate: `"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/testsuite"`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-import-sdk-catchall",
		SourcePattern:  regexp.MustCompile(`"go\.temporal\.io/sdk/(.+)"`),
		TargetTemplate: `"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/$1"`,
		SourceFramework: "temporal",
	},
	// Root SDK package import (go.temporal.io/sdk → velocity SDK root)
	{
		Name:           "temporal-import-sdk-root",
		SourcePattern:  regexp.MustCompile(`"go\.temporal\.io/sdk"`),
		TargetTemplate: `velocity "github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go"`,
		SourceFramework: "temporal",
	},
	// ─── Qualified Type Reference Conversions ──────────────────────────────────
	// NOTE: workflow.Context, workflow.Future, workflow.Info are kept as workflow.X
	// because the velocity workflow sub-package provides type aliases for these.
	// This ensures the "workflow" import is preserved by the unused import remover.
	// NOTE: activity.Context is handled above (mapped to *activity.Context via the activity sub-package).
	{
		Name:           "temporal-client-type",
		SourcePattern:  regexp.MustCompile(`\bclient\.Client\b`),
		TargetTemplate: `client.Client`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-client-start-options",
		SourcePattern:  regexp.MustCompile(`\bclient\.StartWorkflowOptions\b`),
		TargetTemplate: `client.StartWorkflowOptions`,
		SourceFramework: "temporal",
	},


	{
		Name:           "temporal-temporalnexus-ref",
		SourcePattern:  regexp.MustCompile(`\btemporalnexus\.`),
		TargetTemplate: `relay.`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-workflow-package-ref",
		SourcePattern:  regexp.MustCompile(`\bworkflow\.(ExecuteActivity|GetSignalChannel|SetQueryHandler|SetUpdateHandler|NewTimer|Sleep|SideEffect|GetInfo|GetLogger|WithCancel|SignalExternalWorkflow|GetVersion|UpsertSearchAttributes|UpsertMemo|ContinueAsNew|ExecuteChildWorkflow|NewChildWorkflowStub|NewActivityStub|NewRandom)\b`),
		TargetTemplate: `workflow.$1`,
		SourceFramework: "temporal",
	},
	// NOTE: activity.GetInfo, activity.Heartbeat, activity.RecordHeartbeat are kept
	// as activity.X since the velocity activity sub-package provides these functions.
	// ─── temporal.* package-level references ─────────────────────────────────────
	// Convert temporal.Client and temporal.StartWorkflowOptions to client.X
	// since the client subpackage is imported as "client".
	{
		Name:           "temporal-client-ref",
		SourcePattern:  regexp.MustCompile(`\btemporal\.Client\b`),
		TargetTemplate: `client.Client`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-start-workflow-options-ref",
		SourcePattern:  regexp.MustCompile(`\btemporal\.StartWorkflowOptions\b`),
		TargetTemplate: `client.StartWorkflowOptions`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-new-client-ref",
		SourcePattern:  regexp.MustCompile(`\btemporal\.NewClient\b`),
		TargetTemplate: `client.New`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-dial-ref",
		SourcePattern:  regexp.MustCompile(`\btemporal\.Dial\b`),
		TargetTemplate: `client.New`,
		SourceFramework: "temporal",
	},
	// ─── temporal.* root package function/type references ────────────────────────
	// These convert temporal.X() calls to velocity.X() since the root SDK package
	// is imported as: velocity "github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go"
	{
		Name:           "temporal-new-search-attributes",
		SourcePattern:  regexp.MustCompile(`\btemporal\.NewSearchAttributes\b`),
		TargetTemplate: `velocity.NewSearchAttributes`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-new-search-attribute-key-string",
		SourcePattern:  regexp.MustCompile(`\btemporal\.NewSearchAttributeKeyString\b`),
		TargetTemplate: `velocity.NewSearchAttributeKeyString`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-priority-type",
		SourcePattern:  regexp.MustCompile(`\btemporal\.Priority\b`),
		TargetTemplate: `velocity.Priority`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-retry-policy-type",
		SourcePattern:  regexp.MustCompile(`\btemporal\.RetryPolicy\b`),
		TargetTemplate: `velocity.RetryPolicy`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-application-error-type",
		SourcePattern:  regexp.MustCompile(`\btemporal\.ApplicationError\b`),
		TargetTemplate: `velocity.ApplicationError`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-canceled-error-type",
		SourcePattern:  regexp.MustCompile(`\btemporal\.CanceledError\b`),
		TargetTemplate: `velocity.CanceledError`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-failure-type",
		SourcePattern:  regexp.MustCompile(`\btemporal\.Failure\b`),
		TargetTemplate: `velocity.Failure`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-activity-error-type",
		SourcePattern:  regexp.MustCompile(`\btemporal\.ActivityError\b`),
		TargetTemplate: `velocity.ActivityError`,
		SourceFramework: "temporal",
	},
	{
		Name:           "temporal-child-workflow-error-type",
		SourcePattern:  regexp.MustCompile(`\btemporal\.ChildWorkflowError\b`),
		TargetTemplate: `velocity.ChildWorkflowError`,
		SourceFramework: "temporal",
	},
	// ─── go.temporal.io/api import conversions ────────────────────────────────────
	// NOTE: go.temporal.io/api/* imports are kept as-is because they reference
	// protobuf types used with gRPC. The Velocity SDK provides compatibility
	// types where needed, but the original API types remain for gRPC operations.
	// ─── Catch-all temporal.* → velocity.* for remaining root package refs ────────
	// This MUST be last so specific patterns above take priority.
	{
		Name:           "temporal-root-catchall",
		SourcePattern:  regexp.MustCompile(`\btemporal\.(New\w+|Is\w+Error)`),
		TargetTemplate: `velocity.$1`,
		SourceFramework: "temporal",
	},
	// ─── Lambda Worker API Compatibility ────────────────────────────────────────
	{
		Name:           "temporal-lambdaworker-run-worker",
		SourcePattern:  regexp.MustCompile(`lambdaworker\.RunWorker\((\w+),\s*(\w+)\)`),
		TargetTemplate: `lambdaworker.RunWorkerWithVersion($1, $2)`,
		SourceFramework: "temporal",
	},
}

// ─── Restate → Velocity Patterns ─────────────────────────────────────────────

var RestatePatterns = []*MigrationPattern{
	{
		Name:           "restate-import",
		SourcePattern:  regexp.MustCompile(`"github\.com/restatedev/sdk-go"`),
		TargetTemplate: `"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go"`,
		SourceFramework: "restate",
	},
	{
		Name:           "restate-service-func",
		SourcePattern:  regexp.MustCompile(`func\s+(\w+)\s*\(ctx\s+\*restate\.Context`),
		TargetTemplate: `func $1(ctx *velocity.WorkflowContext`,
		SourceFramework: "restate",
	},
	{
		Name:           "restate-ctx-call",
		SourcePattern:  regexp.MustCompile(`ctx\.Call\s*\(\s*(\w+)\s*,`),
		TargetTemplate: `ctx.ExecuteActivity($1,`,
		SourceFramework: "restate",
	},
	{
		Name:           "restate-ctx-sleep",
		SourcePattern:  regexp.MustCompile(`ctx\.Sleep\s*\(`),
		TargetTemplate: `ctx.Sleep(`,
		SourceFramework: "restate",
	},
	{
		Name:           "restate-ctx-get",
		SourcePattern:  regexp.MustCompile(`ctx\.Get\s*\(\s*['"](\w+)['"]`),
		TargetTemplate: `ctx.GetState("$1")`,
		SourceFramework: "restate",
	},
	{
		Name:           "restate-ctx-set",
		SourcePattern:  regexp.MustCompile(`ctx\.Set\s*\(\s*['"](\w+)['"]`),
		TargetTemplate: `ctx.SetState("$1"`,
		SourceFramework: "restate",
	},
	// Idempotency key
	{
		Name:           "restate-idempotency-key",
		SourcePattern:  regexp.MustCompile(`ctx\.IdempotencyKey\s*\(`),
		TargetTemplate: `ctx.IdempotencyKey(`,
		SourceFramework: "restate",
	},
	// Service client
	{
		Name:           "restate-service-client",
		SourcePattern:  regexp.MustCompile(`restate\.NewServiceClient\s*\(`),
		TargetTemplate: `velocity.NewClient(`,
		SourceFramework: "restate",
	},
}

// ─── DBOS → Velocity Patterns ────────────────────────────────────────────────

var DBOSPatterns = []*MigrationPattern{
	{
		Name:           "dbos-import",
		SourcePattern:  regexp.MustCompile(`"github\.com/dbos-inc/dbos-go"`),
		TargetTemplate: `"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go"`,
		SourceFramework: "dbos",
	},
	{
		Name:           "dbos-workflow-func",
		SourcePattern:  regexp.MustCompile(`func\s+(\w+)\s*\(ctx\s+\*dbos\.WorkflowContext`),
		TargetTemplate: `func $1(ctx *velocity.WorkflowContext`,
		SourceFramework: "dbos",
	},
	{
		Name:           "dbos-transaction-func",
		SourcePattern:  regexp.MustCompile(`func\s+(\w+)\s*\(ctx\s+\*dbos\.TransactionContext`),
		TargetTemplate: `func $1(ctx *velocity.ActivityContext`,
		SourceFramework: "dbos",
	},
	{
		Name:           "dbos-execute-activity",
		SourcePattern:  regexp.MustCompile(`ctx\.Run\s*\(`),
		TargetTemplate: `ctx.ExecuteActivity(`,
		SourceFramework: "dbos",
	},
	{
		Name:           "dbos-sleep",
		SourcePattern:  regexp.MustCompile(`dbos\.Sleep\s*\(\s*ctx\s*,`),
		TargetTemplate: `ctx.Sleep(`,
		SourceFramework: "dbos",
	},
	{
		Name:           "dbos-recv",
		SourcePattern:  regexp.MustCompile(`dbos\.Recv\s*\(\s*ctx\s*,`),
		TargetTemplate: `ctx.Recv(`,
		SourceFramework: "dbos",
	},
	// Queue operations
	{
		Name:           "dbos-queue-enqueue",
		SourcePattern:  regexp.MustCompile(`dbos\.Enqueue\s*\(\s*ctx\s*,`),
		TargetTemplate: `ctx.Enqueue(`,
		SourceFramework: "dbos",
	},
	{
		Name:           "dbos-queue-dequeue",
		SourcePattern:  regexp.MustCompile(`dbos\.Dequeue\s*\(\s*ctx\s*,`),
		TargetTemplate: `ctx.Dequeue(`,
		SourceFramework: "dbos",
	},
	// HTTP handler
	{
		Name:           "dbos-http-handler",
		SourcePattern:  regexp.MustCompile(`dbos\.HTTPHandler\s*\(`),
		TargetTemplate: `velocity.HTTPHandler(`,
		SourceFramework: "dbos",
	},
}

// AllPatterns combines all framework patterns.
var AllPatterns = append(append(TemporalPatterns, RestatePatterns...), DBOSPatterns...)

// ─── Inter-Flavor Migration Patterns (Server ↔ Binary ↔ Embedded) ────────────

// InterFlavorPatternSets maps "source→target" to pattern lists for Velocity flavor-to-flavor migration.
var InterFlavorPatternSets = map[string][]*MigrationPattern{
	// ── Server → Binary ──────────────────────────────────────────────────────
	"server→binary": {
		{Name: "server-to-binary-import", SourcePattern: regexp.MustCompile(`"github\.com/velocity-workflow/sdk-go"`), TargetTemplate: `"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/binary"`, SourceFramework: "server"},
		{Name: "server-to-binary-execute-activity", SourcePattern: regexp.MustCompile(`ctx\.ExecuteActivity\(`), TargetTemplate: `ctx.Call(`, SourceFramework: "server"},
		{Name: "server-to-binary-child-workflow", SourcePattern: regexp.MustCompile(`ctx\.ExecuteChildWorkflow\(`), TargetTemplate: `ctx.Call(`, SourceFramework: "server"},
		{Name: "server-to-binary-get-signal", SourcePattern: regexp.MustCompile(`ctx\.GetSignalChannel\(`), TargetTemplate: `ctx.Promise(`, SourceFramework: "server"},
		{Name: "server-to-binary-wait-signal", SourcePattern: regexp.MustCompile(`ctx\.WaitForSignal\(`), TargetTemplate: `ctx.Await(`, SourceFramework: "server"},
		{Name: "server-to-binary-set-state", SourcePattern: regexp.MustCompile(`ctx\.SetState\(`), TargetTemplate: `ctx.Set(`, SourceFramework: "server"},
		{Name: "server-to-binary-get-state", SourcePattern: regexp.MustCompile(`ctx\.GetState\(`), TargetTemplate: `ctx.Get(`, SourceFramework: "server"},
		{Name: "server-to-binary-future", SourcePattern: regexp.MustCompile(`velocity\.Future`), TargetTemplate: `binary.Future`, SourceFramework: "server"},
		{Name: "server-to-binary-new-future", SourcePattern: regexp.MustCompile(`ctx\.NewFuture\(\)`), TargetTemplate: `ctx.NewPromise()`, SourceFramework: "server"},
		{Name: "server-to-binary-new-channel", SourcePattern: regexp.MustCompile(`ctx\.NewChannel\(\)`), TargetTemplate: `ctx.NewPromise()`, SourceFramework: "server"},
		{Name: "server-to-binary-relay-client", SourcePattern: regexp.MustCompile(`ctx\.NewRelayClient\(`), TargetTemplate: `ctx.NewServiceClient(`, SourceFramework: "server"},
		{Name: "server-to-binary-signal-external", SourcePattern: regexp.MustCompile(`ctx\.SignalExternalWorkflow\(`), TargetTemplate: `ctx.Send(`, SourceFramework: "server"},
	},
	// ── Server → Embedded ────────────────────────────────────────────────────
	"server→embedded": {
		{Name: "server-to-embedded-import", SourcePattern: regexp.MustCompile(`"github\.com/velocity-workflow/sdk-go"`), TargetTemplate: `"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/embedded"`, SourceFramework: "server"},
		{Name: "server-to-embedded-execute-activity", SourcePattern: regexp.MustCompile(`ctx\.ExecuteActivity\(`), TargetTemplate: `ctx.Invoke(`, SourceFramework: "server"},
		{Name: "server-to-embedded-child-workflow", SourcePattern: regexp.MustCompile(`ctx\.ExecuteChildWorkflow\(`), TargetTemplate: `ctx.StartChildWorkflow(`, SourceFramework: "server"},
		{Name: "server-to-embedded-get-signal", SourcePattern: regexp.MustCompile(`ctx\.GetSignalChannel\(`), TargetTemplate: `ctx.AwaitSignal(`, SourceFramework: "server"},
		{Name: "server-to-embedded-wait-signal", SourcePattern: regexp.MustCompile(`ctx\.WaitForSignal\(`), TargetTemplate: `ctx.Await(`, SourceFramework: "server"},
		{Name: "server-to-embedded-set-state", SourcePattern: regexp.MustCompile(`ctx\.SetState\(`), TargetTemplate: `ctx.SetState(`, SourceFramework: "server"},
		{Name: "server-to-embedded-get-state", SourcePattern: regexp.MustCompile(`ctx\.GetState\(`), TargetTemplate: `ctx.GetState(`, SourceFramework: "server"},
		{Name: "server-to-embedded-future", SourcePattern: regexp.MustCompile(`velocity\.Future`), TargetTemplate: `embedded.Future`, SourceFramework: "server"},
		{Name: "server-to-embedded-relay-client", SourcePattern: regexp.MustCompile(`ctx\.NewRelayClient\(`), TargetTemplate: `ctx.NewClient(`, SourceFramework: "server"},
	},
	// ── Binary → Server ──────────────────────────────────────────────────────
	"binary→server": {
		{Name: "binary-to-server-import", SourcePattern: regexp.MustCompile(`"github\.com/velocity-workflow/sdk-go/binary"`), TargetTemplate: `"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go"`, SourceFramework: "binary"},
		{Name: "binary-to-server-call", SourcePattern: regexp.MustCompile(`ctx\.Call\(`), TargetTemplate: `ctx.ExecuteActivity(`, SourceFramework: "binary"},
		{Name: "binary-to-server-promise", SourcePattern: regexp.MustCompile(`ctx\.Promise\(`), TargetTemplate: `ctx.GetSignalChannel(`, SourceFramework: "binary"},
		{Name: "binary-to-server-await", SourcePattern: regexp.MustCompile(`ctx\.Await\(`), TargetTemplate: `ctx.WaitForSignal(`, SourceFramework: "binary"},
		{Name: "binary-to-server-set", SourcePattern: regexp.MustCompile(`ctx\.Set\(`), TargetTemplate: `ctx.SetState(`, SourceFramework: "binary"},
		{Name: "binary-to-server-get", SourcePattern: regexp.MustCompile(`ctx\.Get\(`), TargetTemplate: `ctx.GetState(`, SourceFramework: "binary"},
		{Name: "binary-to-server-future", SourcePattern: regexp.MustCompile(`binary\.Future`), TargetTemplate: `velocity.Future`, SourceFramework: "binary"},
		{Name: "binary-to-server-new-promise", SourcePattern: regexp.MustCompile(`ctx\.NewPromise\(\)`), TargetTemplate: `ctx.NewFuture()`, SourceFramework: "binary"},
		{Name: "binary-to-server-service-client", SourcePattern: regexp.MustCompile(`ctx\.NewServiceClient\(`), TargetTemplate: `ctx.NewRelayClient(`, SourceFramework: "binary"},
		{Name: "binary-to-server-send", SourcePattern: regexp.MustCompile(`ctx\.Send\(`), TargetTemplate: `ctx.SignalExternalWorkflow(`, SourceFramework: "binary"},
	},
	// ── Binary → Embedded ────────────────────────────────────────────────────
	"binary→embedded": {
		{Name: "binary-to-embedded-import", SourcePattern: regexp.MustCompile(`"github\.com/velocity-workflow/sdk-go/binary"`), TargetTemplate: `"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/embedded"`, SourceFramework: "binary"},
		{Name: "binary-to-embedded-call", SourcePattern: regexp.MustCompile(`ctx\.Call\(`), TargetTemplate: `ctx.Invoke(`, SourceFramework: "binary"},
		{Name: "binary-to-embedded-promise", SourcePattern: regexp.MustCompile(`ctx\.Promise\(`), TargetTemplate: `ctx.AwaitSignal(`, SourceFramework: "binary"},
		{Name: "binary-to-embedded-set", SourcePattern: regexp.MustCompile(`ctx\.Set\(`), TargetTemplate: `ctx.SetState(`, SourceFramework: "binary"},
		{Name: "binary-to-embedded-get", SourcePattern: regexp.MustCompile(`ctx\.Get\(`), TargetTemplate: `ctx.GetState(`, SourceFramework: "binary"},
		{Name: "binary-to-embedded-future", SourcePattern: regexp.MustCompile(`binary\.Future`), TargetTemplate: `embedded.Future`, SourceFramework: "binary"},
		{Name: "binary-to-embedded-service-client", SourcePattern: regexp.MustCompile(`ctx\.NewServiceClient\(`), TargetTemplate: `ctx.NewClient(`, SourceFramework: "binary"},
		{Name: "binary-to-embedded-send", SourcePattern: regexp.MustCompile(`ctx\.Send\(`), TargetTemplate: `ctx.Signal(`, SourceFramework: "binary"},
	},
	// ── Embedded → Server ────────────────────────────────────────────────────
	"embedded→server": {
		{Name: "embedded-to-server-import", SourcePattern: regexp.MustCompile(`"github\.com/velocity-workflow/sdk-go/embedded"`), TargetTemplate: `"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go"`, SourceFramework: "embedded"},
		{Name: "embedded-to-server-invoke", SourcePattern: regexp.MustCompile(`ctx\.Invoke\(`), TargetTemplate: `ctx.ExecuteActivity(`, SourceFramework: "embedded"},
		{Name: "embedded-to-server-child-wf", SourcePattern: regexp.MustCompile(`ctx\.StartChildWorkflow\(`), TargetTemplate: `ctx.ExecuteChildWorkflow(`, SourceFramework: "embedded"},
		{Name: "embedded-to-server-await-signal", SourcePattern: regexp.MustCompile(`ctx\.AwaitSignal\(`), TargetTemplate: `ctx.GetSignalChannel(`, SourceFramework: "embedded"},
		{Name: "embedded-to-server-future", SourcePattern: regexp.MustCompile(`embedded\.Future`), TargetTemplate: `velocity.Future`, SourceFramework: "embedded"},
		{Name: "embedded-to-server-client", SourcePattern: regexp.MustCompile(`ctx\.NewClient\(`), TargetTemplate: `ctx.NewRelayClient(`, SourceFramework: "embedded"},
	},
	// ── Embedded → Binary ────────────────────────────────────────────────────
	"embedded→binary": {
		{Name: "embedded-to-binary-import", SourcePattern: regexp.MustCompile(`"github\.com/velocity-workflow/sdk-go/embedded"`), TargetTemplate: `"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/binary"`, SourceFramework: "embedded"},
		{Name: "embedded-to-binary-invoke", SourcePattern: regexp.MustCompile(`ctx\.Invoke\(`), TargetTemplate: `ctx.Call(`, SourceFramework: "embedded"},
		{Name: "embedded-to-binary-child-wf", SourcePattern: regexp.MustCompile(`ctx\.StartChildWorkflow\(`), TargetTemplate: `ctx.Call(`, SourceFramework: "embedded"},
		{Name: "embedded-to-binary-await-signal", SourcePattern: regexp.MustCompile(`ctx\.AwaitSignal\(`), TargetTemplate: `ctx.Promise(`, SourceFramework: "embedded"},
		{Name: "embedded-to-binary-set-state", SourcePattern: regexp.MustCompile(`ctx\.SetState\(`), TargetTemplate: `ctx.Set(`, SourceFramework: "embedded"},
		{Name: "embedded-to-binary-get-state", SourcePattern: regexp.MustCompile(`ctx\.GetState\(`), TargetTemplate: `ctx.Get(`, SourceFramework: "embedded"},
		{Name: "embedded-to-binary-future", SourcePattern: regexp.MustCompile(`embedded\.Future`), TargetTemplate: `binary.Future`, SourceFramework: "embedded"},
		{Name: "embedded-to-binary-client", SourcePattern: regexp.MustCompile(`ctx\.NewClient\(`), TargetTemplate: `ctx.NewServiceClient(`, SourceFramework: "embedded"},
		{Name: "embedded-to-binary-signal", SourcePattern: regexp.MustCompile(`ctx\.Signal\(`), TargetTemplate: `ctx.Send(`, SourceFramework: "embedded"},
	},
}

// GetInterFlavorPatterns returns patterns for a specific source→target migration.
func GetInterFlavorPatterns(source, target string) []*MigrationPattern {
	key := source + "→" + target
	return InterFlavorPatternSets[key]
}

// ─── Framework Detection ─────────────────────────────────────────────────────

// DetectResult holds the detected framework and confidence.
type DetectResult struct {
	Framework  string
	Confidence float64
	Evidence   []string
}

// DetectFramework detects which framework a Go file uses.
func DetectFramework(content string) DetectResult {
	scores := map[string]float64{"temporal": 0, "restate": 0, "dbos": 0, "server": 0, "binary": 0, "embedded": 0}
	evidence := map[string][]string{}

	checks := []struct {
		pattern   *regexp.Regexp
		framework string
		score     float64
		desc      string
	}{
		{regexp.MustCompile(`go\.temporal\.io/sdk`), "temporal", 3, "Temporal SDK import"},
		{regexp.MustCompile(`workflow\.Context`), "temporal", 2, "workflow.Context usage"},
		{regexp.MustCompile(`workflow\.ExecuteActivity`), "temporal", 2, "workflow.ExecuteActivity"},
		{regexp.MustCompile(`workflow\.GetSearchAttributes`), "temporal", 1, "workflow.GetSearchAttributes"},
		{regexp.MustCompile(`workflow\.SetUpdateHandler`), "temporal", 1, "workflow.SetUpdateHandler"},
		{regexp.MustCompile(`workflow\.ContinueAsNew`), "temporal", 1, "workflow.ContinueAsNew"},
		{regexp.MustCompile(`restatedev/sdk-go`), "restate", 3, "Restate SDK import"},
		{regexp.MustCompile(`restate\.Context`), "restate", 2, "restate.Context usage"},
		{regexp.MustCompile(`ctx\.Call\(`), "restate", 1, "ctx.Call()"},
		{regexp.MustCompile(`restate\.NewServiceClient`), "restate", 1, "restate.NewServiceClient"},
		{regexp.MustCompile(`dbos-inc/dbos-go`), "dbos", 3, "DBOS SDK import"},
		{regexp.MustCompile(`dbos\.WorkflowContext`), "dbos", 2, "dbos.WorkflowContext"},
		{regexp.MustCompile(`dbos\.TransactionContext`), "dbos", 2, "dbos.TransactionContext"},
		{regexp.MustCompile(`dbos\.Enqueue`), "dbos", 1, "dbos.Enqueue"},
		{regexp.MustCompile(`dbos\.HTTPHandler`), "dbos", 1, "dbos.HTTPHandler"},
		// Velocity Server patterns
		{regexp.MustCompile(`velocity-workflow/sdk-go"`), "server", 3, "Velocity Server SDK import"},
		{regexp.MustCompile(`ctx\.ExecuteActivity\(`), "server", 1, "ctx.ExecuteActivity()"},
		{regexp.MustCompile(`ctx\.GetSignalChannel\(`), "server", 1, "ctx.GetSignalChannel()"},
		{regexp.MustCompile(`ctx\.WaitForSignal\(`), "server", 1, "ctx.WaitForSignal()"},
		// Velocity Binary patterns
		{regexp.MustCompile(`sdk-go/binary`), "binary", 3, "Velocity Binary SDK import"},
		{regexp.MustCompile(`ctx\.NewServiceClient\(`), "binary", 1, "ctx.NewServiceClient()"},
		{regexp.MustCompile(`ctx\.Send\(`), "binary", 1, "ctx.Send()"},
		// Velocity Embedded patterns
		{regexp.MustCompile(`sdk-go/embedded`), "embedded", 3, "Velocity Embedded SDK import"},
		{regexp.MustCompile(`ctx\.Invoke\(`), "embedded", 1, "ctx.Invoke()"},
		{regexp.MustCompile(`ctx\.AwaitSignal\(`), "embedded", 1, "ctx.AwaitSignal()"},
	}

	for _, c := range checks {
		if c.pattern.MatchString(content) {
			scores[c.framework] += c.score
			evidence[c.framework] = append(evidence[c.framework], c.desc)
		}
	}

	best := "temporal"
	bestScore := 0.0
	for fw, score := range scores {
		if score > bestScore {
			best = fw
			bestScore = score
		}
	}

	total := 0.0
	for _, s := range scores {
		total += s
	}
	confidence := 0.0
	if total > 0 {
		confidence = bestScore / total
	}

	return DetectResult{
		Framework:  best,
		Confidence: confidence,
		Evidence:   evidence[best],
	}
}

// ─── File Migration ──────────────────────────────────────────────────────────

// FileResult holds the result of migrating a single file.
type FileResult struct {
	SourcePath       string
	OutputPath       string
	Success          bool
	Error            string
	DetectedFramework string
	Transformations  int
}

// MigrateFile migrates a single Go file's content.
// targetFlavor specifies the target Velocity flavor: "server", "binary", or "embedded".
// Pass "" or "auto" to use the default target (server for temporal/restate, embedded for dbos).
func MigrateFile(content string, sourceFramework string, targetFlavor ...string) (string, FileResult) {
	result := FileResult{Success: true}
	target := "server" // default
	if len(targetFlavor) > 0 && targetFlavor[0] != "" {
		target = targetFlavor[0]
	}

	// Auto-detect if needed
	if sourceFramework == "auto" {
		detection := DetectFramework(content)
		result.DetectedFramework = detection.Framework
		if detection.Confidence < 0.3 {
			// Low confidence: return content unchanged but mark as success
			// (file will be copied as-is)
			result.Success = true
			result.Error = fmt.Sprintf("low confidence: %s (%.2f)", detection.Framework, detection.Confidence)
			return content, result
		}
		sourceFramework = detection.Framework
	} else {
		result.DetectedFramework = sourceFramework
	}

	// Check if this is an inter-flavor migration (Velocity source → different Velocity target)
	velocityFlavors := map[string]bool{"server": true, "binary": true, "embedded": true}
	if velocityFlavors[sourceFramework] && sourceFramework != target {
		patterns := GetInterFlavorPatterns(sourceFramework, target)
		if patterns == nil {
			result.Success = false
			result.Error = fmt.Sprintf("no inter-flavor patterns: %s → %s", sourceFramework, target)
			return content, result
		}
		migrated := content
		count := 0
		for _, p := range patterns {
			newText := p.SourcePattern.ReplaceAllString(migrated, p.TargetTemplate)
			if newText != migrated {
				count++
				migrated = newText
			}
		}
		result.Transformations = count
		return migrated, result
	}

	// Select patterns for external framework migrations
	var patterns []*MigrationPattern
	switch sourceFramework {
	case "temporal":
		patterns = TemporalPatterns
	case "restate":
		patterns = RestatePatterns
	case "dbos":
		patterns = DBOSPatterns
	default:
		result.Success = false
		result.Error = fmt.Sprintf("unknown framework: %s", sourceFramework)
		return content, result
	}

	// Apply transformations
	migrated := content
	count := 0
	for _, p := range patterns {
		newText := p.SourcePattern.ReplaceAllString(migrated, p.TargetTemplate)
		if newText != migrated {
			count++
			migrated = newText
		}
	}

	// Deduplicate import lines (multiple source imports may map to same target)
	migrated = deduplicateImports(migrated)

	result.Transformations = count
	return migrated, result
}

// deduplicateImports removes duplicate import lines within import blocks.
// Uses a line-based approach to correctly handle parentheses inside comments.
// Also handles same-path imports with different aliases (keeps the aliased version).
func deduplicateImports(content string) string {
	lines := strings.Split(content, "\n")
	var result []string
	i := 0
	for i < len(lines) {
		trimmed := strings.TrimSpace(lines[i])
		if trimmed == "import (" {
			// Found start of import block
			var blockLines []string
			i++
			for i < len(lines) {
				t := strings.TrimSpace(lines[i])
				if t == ")" {
					i++
					break
				}
				blockLines = append(blockLines, lines[i])
				i++
			}
			// Deduplicate: track by package path, prefer aliased imports
			seenPaths := map[string]int{} // pkgPath → index in deduped
			var deduped []string
			for _, line := range blockLines {
				t := strings.TrimSpace(line)
				if t == "" || t == "//" {
					if len(deduped) > 0 && strings.TrimSpace(deduped[len(deduped)-1]) != "" {
						deduped = append(deduped, "")
					}
					continue
				}
				// Extract package path from this import line
				pkgPath := extractImportPath(t)
				if pkgPath == "" {
					deduped = append(deduped, line)
					continue
				}
				if prevIdx, ok := seenPaths[pkgPath]; ok {
					// Same path already seen: keep the one with an alias
					hasAlias := extractImportAlias(t) != ""
					prevHasAlias := extractImportAlias(strings.TrimSpace(deduped[prevIdx])) != ""
					if hasAlias && !prevHasAlias {
						// New one has alias, old one doesn't: replace
						deduped[prevIdx] = line
					}
					// Otherwise keep the existing one (it has alias or both are same)
				} else {
					seenPaths[pkgPath] = len(deduped)
					deduped = append(deduped, line)
				}
			}
			// Remove trailing blank lines
			for len(deduped) > 0 && strings.TrimSpace(deduped[len(deduped)-1]) == "" {
				deduped = deduped[:len(deduped)-1]
			}
			result = append(result, "import (")
			result = append(result, deduped...)
			result = append(result, ")")
		} else {
			result = append(result, lines[i])
			i++
		}
	}
	return strings.Join(result, "\n")
}

// ─── Project Scanner ─────────────────────────────────────────────────────────

var skipDirs = map[string]bool{
	"vendor": true, ".git": true, "node_modules": true,
	"bin": true, "obj": true, "target": true,
}

// ScanGoFiles recursively finds all .go files in a directory.
func ScanGoFiles(rootDir string) ([]string, error) {
	var files []string
	err := filepath.Walk(rootDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return nil // skip inaccessible
		}
		if info.IsDir() && skipDirs[info.Name()] {
			return filepath.SkipDir
		}
		if !info.IsDir() && strings.HasSuffix(info.Name(), ".go") {
			files = append(files, path)
		}
		return nil
	})
	return files, err
}

// HasWorkflowContent checks if a Go file contains workflow-related patterns.
func HasWorkflowContent(content string) bool {
	indicators := []string{
		"go.temporal.io", "restatedev", "dbos-inc",
		"workflow.Context", "activity.Context",
		"ExecuteActivity", "workflow.Sleep",
		"restate.Context", "dbos.WorkflowContext",
		"velocity-workflow/sdk-go", "sdk-go/binary",
		"sdk-go/embedded", "ctx.Invoke(", "ctx.Call(",
	}
	for _, ind := range indicators {
		if strings.Contains(content, ind) {
			return true
		}
	}
	return false
}

// ─── Bulk Migration ──────────────────────────────────────────────────────────

// BulkResult holds the result of a bulk migration.
type BulkResult struct {
	TotalFiles int
	Migrated   int
	Failed     int
	Skipped    int
	Results    []FileResult
	Report     *InterventionReport // Post-migration intervention report
}

// BulkMigrate migrates all Go workflow files in a directory.
// targetFlavor specifies the target Velocity flavor (server/binary/embedded).
func BulkMigrate(sourceDir, outputDir, sourceFramework string, dryRun bool, targetFlavor ...string) (*BulkResult, error) {
	result := &BulkResult{}

	// Walk ALL files in the source directory
	err := filepath.Walk(sourceDir, func(filePath string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		relPath, _ := filepath.Rel(sourceDir, filePath)
		outPath := filepath.Join(outputDir, relPath)

		// Skip hidden directories and common non-project dirs
		if info.IsDir() {
			base := filepath.Base(filePath)
			if strings.HasPrefix(base, ".") || base == "node_modules" || base == "vendor" || base == "__pycache__" {
				return filepath.SkipDir
			}
			// Skip protobuf definition directories that must keep original go.temporal.io/api imports
			if strings.Contains(relPath, string(filepath.Separator)+"temporal"+string(filepath.Separator)+"api"+string(filepath.Separator)) ||
				strings.Contains(relPath, "temporal/api/") {
				return filepath.SkipDir
			}
			if !dryRun {
				os.MkdirAll(outPath, 0755)
			}
			return nil
		}

		result.TotalFiles++

		// For non-Go files, just copy them as-is
		if filepath.Ext(filePath) != ".go" {
			if !dryRun {
				data, err := os.ReadFile(filePath)
				if err != nil {
					result.Failed++
					result.Results = append(result.Results, FileResult{
						SourcePath: filePath,
						Success:    false,
						Error:      err.Error(),
					})
					return nil
				}
				if err := os.WriteFile(outPath, data, 0644); err != nil {
					result.Failed++
				} else {
					result.Migrated++
					result.Results = append(result.Results, FileResult{
						SourcePath: filePath,
						OutputPath: outPath,
						Success:    true,
					})
				}
			} else {
				result.Migrated++
			}
			return nil
		}

		// For Go files, always apply transformations (imports may reference SDK packages
		// even in files without workflow content).
		// EXCEPTION: .pb.go files (protobuf generated) are copied as-is because they
		// contain protobuf reflection code that must keep go.temporal.io/api imports.
		if strings.HasSuffix(filePath, ".pb.go") {
			if !dryRun {
				data, readErr := os.ReadFile(filePath)
				if readErr != nil {
					result.Failed++
					result.Results = append(result.Results, FileResult{
						SourcePath: filePath,
						Success:    false,
						Error:      readErr.Error(),
					})
					return nil
				}
				if writeErr := os.WriteFile(outPath, data, 0644); writeErr != nil {
					result.Failed++
				} else {
					result.Migrated++
					result.Results = append(result.Results, FileResult{
						SourcePath: filePath,
						OutputPath: outPath,
						Success:    true,
					})
				}
			} else {
				result.Migrated++
			}
			return nil
		}

		content, err := os.ReadFile(filePath)
		if err != nil {
			result.Failed++
			result.Results = append(result.Results, FileResult{
				SourcePath: filePath,
				Success:    false,
				Error:      err.Error(),
			})
			return nil
		}

		migrated, fileResult := MigrateFile(string(content), sourceFramework, targetFlavor...)
		fileResult.SourcePath = filePath

		if !HasWorkflowContent(string(content)) && fileResult.Transformations == 0 {
			// No workflow content and no transformations applied - count as skipped
			// but still write the (possibly unchanged) file
			if !dryRun {
				if err := os.WriteFile(outPath, []byte(migrated), 0644); err != nil {
					result.Failed++
				} else {
					result.Skipped++
					fileResult.OutputPath = outPath
					fileResult.Success = true
					result.Results = append(result.Results, fileResult)
				}
			} else {
				result.Skipped++
			}
			return nil
		}

		if fileResult.Success && !dryRun {
			os.MkdirAll(filepath.Dir(outPath), 0755)
			if err := os.WriteFile(outPath, []byte(migrated), 0644); err != nil {
				fileResult.Success = false
				fileResult.Error = err.Error()
				result.Failed++
			} else {
				fileResult.OutputPath = outPath
				result.Migrated++
			}
		} else if fileResult.Success {
			result.Migrated++
		} else {
			result.Failed++
		}

		result.Results = append(result.Results, fileResult)
		return nil
	})

	if err != nil {
		return nil, fmt.Errorf("walking source directory: %w", err)
	}

	// Post-migration steps: run for temporal migrations or when auto-detected
	// (sourceFramework stays "auto" at this level since per-file detection doesn't update it)
	isTemporalMigration := sourceFramework == "temporal" || (sourceFramework == "auto" && result.Migrated > 0)
	if !dryRun && isTemporalMigration {
		// Transform go.mod to use Velocity SDK
		if goModPath := filepath.Join(outputDir, "go.mod"); fileExists(goModPath) {
			if modErr := transformGoMod(goModPath); modErr != nil {
				fmt.Fprintf(os.Stderr, "Warning: go.mod transformation failed: %v\n", modErr)
			}
		}

		// Post-process all migrated Go files:
		// - Remove unused imports
		// - Fix platform-specific code (e.g., Unix-only syscalls)
		for _, r := range result.Results {
			if r.Success && r.OutputPath != "" && strings.HasSuffix(r.OutputPath, ".go") {
				postProcessFile(r.OutputPath)
			}
		}

		// Patch worker build.go to include velocity SDK replace directive
		// in the generated temporary worker go.mod
		workerBuildGo := filepath.Join(outputDir, "internal", "workerctl", "build.go")
		if fileExists(workerBuildGo) {
			patchWorkerBuildGo(workerBuildGo)
		}
	}

	// Generate intervention report for non-dry-run migrations
	if !dryRun {
		report, reportErr := GenerateInterventionReport(outputDir)
		if reportErr == nil {
			result.Report = report
		}
	}

	return result, nil
}

// ─── Post-Migration Helpers ─────────────────────────────────────────────────────

// fileExists returns true if the path exists and is a regular file.
func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

// patchWorkerBuildGo patches the worker build.go to include the velocity SDK
// replace directive in the generated temporary worker go.mod template.
func patchWorkerBuildGo(filePath string) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return
	}
	content := string(data)

	// The go.mod template ends with a line like:
	//   replace github.com/temporalio/omes/workers/go/harness/api => ../harness/api`
	// We need to add velocity SDK require + replace before the closing backtick.
	old := "replace github.com/temporalio/omes/workers/go/harness/api => ../harness/api"
	replacement := old + "\nrequire github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go v0.0.0\nreplace github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go => ../../../../velocity-sdk-go"

	if strings.Contains(content, old) && !strings.Contains(content, "velocity-workflow/sdk-go") {
		content = strings.Replace(content, old, replacement, 1)
		os.WriteFile(filePath, []byte(content), 0644)
	}
}

// transformGoMod rewrites go.mod to replace go.temporal.io/sdk with the Velocity SDK.
func transformGoMod(goModPath string) error {
	data, err := os.ReadFile(goModPath)
	if err != nil {
		return err
	}
	content := string(data)

	// Replace go.temporal.io/sdk require line with Velocity SDK
	temporalSDKRe := regexp.MustCompile(`(?m)^\s*go\.temporal\.io/sdk\s+v[\w.\-]+\s*$`)
	content = temporalSDKRe.ReplaceAllString(content, "\tgithub.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go v0.0.0")

	// Add replace directive for local Velocity SDK if not already present
	if !strings.Contains(content, "github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go =>") {
		// Find the replace block or create one
		replaceBlockRe := regexp.MustCompile(`(?s)(replace\s*\()`)
		if replaceBlockRe.MatchString(content) {
			content = replaceBlockRe.ReplaceAllString(content,
				"$1\n\t// Use local Velocity SDK\n\tgithub.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go => ../velocity-sdk-go\n")
		} else {
			// Add a new replace block at the end
			content += "\nreplace github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go => ../velocity-sdk-go\n"
		}
	}

	return os.WriteFile(goModPath, []byte(content), 0644)
}

// postProcessFile applies post-migration fixes to a single Go file:
// - Removes unused imports
// - Fixes platform-specific syscall code for cross-platform compatibility
func postProcessFile(filePath string) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return
	}
	content := string(data)
	original := content

	// Fix platform-specific syscall code
	content = fixPlatformSyscalls(content)

	// Remove unused imports
	content = removeUnusedImports(content)

	if content != original {
		os.WriteFile(filePath, []byte(content), 0644)
	}
}

// fixPlatformSyscalls replaces Unix-only syscall patterns with cross-platform alternatives.
func fixPlatformSyscalls(content string) string {
	// Replace: &syscall.SysProcAttr{Setpgid: true}
	// With an empty SysProcAttr (cross-platform safe)
	setpgidRe := regexp.MustCompile(`&syscall\.SysProcAttr\{Setpgid:\s*true\}`)
	content = setpgidRe.ReplaceAllString(content, `&syscall.SysProcAttr{}`)

	// Replace: syscall.Kill(-<expr>.Pid, syscall.SIG<ANY>)
	// With: <expr>.Kill() (cross-platform)
	// Handles: syscall.Kill(-process.Pid, ...), syscall.Kill(-cmd.Process.Pid, ...)
	syscallKillRe := regexp.MustCompile(`syscall\.Kill\(-(\w+(?:\.\w+)*\.Pid),\s*syscall\.\w+\)`)
	content = syscallKillRe.ReplaceAllStringFunc(content, func(match string) string {
		sub := syscallKillRe.FindStringSubmatch(match)
		if sub != nil {
			// sub[1] is like "process.Pid" or "cmd.Process.Pid"
			// Remove ".Pid" to get the process variable
			procVar := strings.TrimSuffix(sub[1], ".Pid")
			return procVar + ".Kill()"
		}
		return match
	})

	// Replace any remaining syscall.Kill calls with a no-op + error
	// (these are Unix-only and won't compile on Windows)
	remainingKillRe := regexp.MustCompile(`syscall\.Kill\([^)]+\)`)
	content = remainingKillRe.ReplaceAllString(content, `fmt.Errorf("syscall.Kill not supported on this platform")`)

	return content
}

// removeUnusedImports removes import lines for packages not referenced in the file body.
func removeUnusedImports(content string) string {
	// Use a line-based approach to avoid regex issues with parens in comments
	lines := strings.Split(content, "\n")
	inImportBlock := false
	importBlockFound := false
	var importBlockLines []string
	var preImportLines []string  // package decl, comments before import block
	var postImportLines []string // everything after import block

	// First pass: separate pre-import, import block, and post-import
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if !inImportBlock && !importBlockFound && (trimmed == "import (" || strings.HasPrefix(trimmed, "import (")) {
			inImportBlock = true
			importBlockFound = true
			importBlockLines = append(importBlockLines, line)
			continue
		}
		if inImportBlock {
			importBlockLines = append(importBlockLines, line)
			if trimmed == ")" {
				inImportBlock = false
			}
			continue
		}
		if !importBlockFound {
			preImportLines = append(preImportLines, line)
		} else {
			postImportLines = append(postImportLines, line)
		}
	}

	// If no import block found, return content unchanged
	if !importBlockFound {
		return content
	}

	// Body content for usage checking = pre-import + post-import
	allBodyLines := append(preImportLines, postImportLines...)
	bodyContent := strings.Join(allBodyLines, "\n")

	// Process the import block: filter unused imports
	var kept []string
	for _, line := range importBlockLines {
		trimmed := strings.TrimSpace(line)
		// Keep import keyword, closing paren, blank lines, and comments
		if trimmed == "import (" || trimmed == ")" || trimmed == "" || strings.HasPrefix(trimmed, "//") {
			kept = append(kept, line)
			continue
		}

		// Always keep blank imports (_) and dot imports (.)
		if strings.HasPrefix(trimmed, "_ ") || strings.HasPrefix(trimmed, ". ") {
			kept = append(kept, line)
			continue
		}

		// Extract package path
		pkgPath := extractImportPath(trimmed)
		if pkgPath == "" {
			kept = append(kept, line)
			continue
		}

		pkgName := extractPackageName(pkgPath)
		alias := extractImportAlias(trimmed)
		if alias != "" {
			pkgName = alias
		}

		// Check if the package name is used in the body
		usageRe := regexp.MustCompile(`\b` + regexp.QuoteMeta(pkgName) + `\.`)
		if usageRe.MatchString(bodyContent) {
			kept = append(kept, line)
		}
	}

	// Remove trailing blank lines before closing paren
	for len(kept) > 1 && strings.TrimSpace(kept[len(kept)-1]) == "" {
		kept = kept[:len(kept)-1]
	}

	// Reconstruct: pre-import lines, then import block, then post-import lines
	importBlock := strings.Join(kept, "\n")
	preImport := strings.Join(preImportLines, "\n")
	postImport := strings.Join(postImportLines, "\n")
	output := preImport + "\n" + importBlock + "\n" + postImport
	return output
}

// extractImportPath extracts the package path from an import line.
func extractImportPath(importLine string) string {
	// Match quoted path
	re := regexp.MustCompile(`"([^"]+)"`)
	m := re.FindStringSubmatch(importLine)
	if m != nil {
		return m[1]
	}
	return ""
}

// extractImportAlias extracts the alias from an import line, if present.
func extractImportAlias(importLine string) string {
	// Match: alias "path" but NOT _ "path" or . "path"
	re := regexp.MustCompile(`^\s*(\w+)\s+"`)
	m := re.FindStringSubmatch(importLine)
	if m != nil && m[1] != "_" && m[1] != "." {
		return m[1]
	}
	return ""
}

// extractPackageName returns the default package name for an import path.
func extractPackageName(pkgPath string) string {
	// Handle known special cases where the package name differs from the last path segment
	specials := map[string]string{
		"go.uber.org/zap":                                    "zap",
		"go.temporal.io/api/enums/v1":                        "enums",
		"go.temporal.io/api/nexus/v1":                        "nexus",
		"go.temporal.io/api/operatorservice/v1":              "operatorservice",
		"go.temporal.io/api/serviceerror":                    "serviceerror",
		"go.temporal.io/api/history/v1":                      "history",
		"go.temporal.io/api/workflow/v1":                     "workflow",
		"go.temporal.io/api/workflowservice/v1":              "workflowservice",
		"go.temporal.io/api/common/v1":                       "common",
		"go.temporal.io/api/failure/v1":                      "failure",
		"google.golang.org/grpc/codes":                       "codes",
		"google.golang.org/grpc/status":                      "status",
		"google.golang.org/protobuf/encoding/protojson":      "protojson",
		"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go":                "velocity",
		"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/client":         "client",
		"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/workflow":       "workflow",
		"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/activity":       "activity",
		"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/converter":      "converter",
		"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/testsuite":      "testsuite",
		"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/log":            "log",
		"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/enums/v1":   "enums",
		"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/common/v1":  "common",
		"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/namespace/v1": "namespace",
		"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/history/v1": "history",
		"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/workflowservice/v1": "workflowservice",
		"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/operatorservice/v1": "operatorservice",
		"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/serviceerror": "serviceerror",
		"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/nexus/v1":   "nexus",
		"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/failure/v1": "failure",
		"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/workflow/v1": "workflow",
		"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/api/batch/v1":   "batch",
		"github.com/pelletier/go-toml/v2":                    "toml",
		"github.com/shirou/gopsutil/v4":                      "gopsutil",
		"github.com/shirou/gopsutil/v4/cpu":                  "cpu",
		"github.com/shirou/gopsutil/v4/mem":                  "mem",
		"github.com/shirou/gopsutil/v4/process":              "process",
		"github.com/parquet-go/parquet-go":                   "parquet",
		"github.com/stretchr/testify/assert":                 "assert",
		"github.com/stretchr/testify/require":                "require",
		"github.com/spf13/cobra":                             "cobra",
		"github.com/spf13/pflag":                             "pflag",
		"golang.org/x/mod/modfile":                           "modfile",
		"gopkg.in/yaml.v3":                                  "yaml",
	}
	if name, ok := specials[pkgPath]; ok {
		return name
	}
	// For versioned paths like ".../v2", ".../v3", try the parent segment
	parts := strings.Split(pkgPath, "/")
	last := parts[len(parts)-1]
	if len(last) >= 2 && last[0] == 'v' && last[1] >= '0' && last[1] <= '9' {
		// Versioned path - use the segment before the version
		if len(parts) >= 2 {
			return parts[len(parts)-2]
		}
	}
	return last
}

// ─── Intervention Report ─────────────────────────────────────────────────────────

// InterventionItem describes a single area that may need manual attention.
type InterventionItem struct {
	File       string
	Line       int
	Category   string // "import", "type", "api", "grpc", "protobuf", "platform"
	Severity   string // "error", "warning", "info"
	Message    string
	Suggestion string
}

// InterventionReport summarizes areas needing manual intervention after migration.
type InterventionReport struct {
	Items        []InterventionItem
	TotalErrors  int
	TotalWarns   int
	TotalInfo    int
}

// GenerateInterventionReport scans migrated files for patterns that may need
// manual attention. It returns a report listing potential issues.
func GenerateInterventionReport(outputDir string) (*InterventionReport, error) {
	report := &InterventionReport{}

	files, err := ScanGoFiles(outputDir)
	if err != nil {
		return nil, fmt.Errorf("scanning output: %w", err)
	}

	// Patterns that indicate potential issues in migrated code
	checks := []struct {
		name     string
		pattern  *regexp.Regexp
		category string
		severity string
		message  string
		suggest  string
	}{
		{
			name:     "remaining-temporal-sdk-import",
			pattern:  regexp.MustCompile(`"go\.temporal\.io/sdk`),
			category: "import",
			severity: "error",
			message:  "Unmigrated Temporal SDK import found",
			suggest:  "Replace with the Velocity SDK equivalent",
		},
		{
			name:     "temporal-api-import-retained",
			pattern:  regexp.MustCompile(`"go\.temporal\.io/api/`),
			category: "import",
			severity: "info",
			message:  "Temporal API protobuf import retained (expected)",
			suggest:  "This is correct - protobuf types from go.temporal.io/api are used for compatibility",
		},
		{
			name:     "grpc-import",
			pattern:  regexp.MustCompile(`"google\.golang\.org/grpc"`),
			category: "grpc",
			severity: "warning",
			message:  "gRPC import retained (Velocity uses HTTP/VCTP)",
			suggest:  "If this is for server communication, consider using the Velocity client API instead",
		},

		{
			name:     "protobuf-import",
			pattern:  regexp.MustCompile(`"google\.golang\.org/protobuf/`),
			category: "protobuf",
			severity: "warning",
			message:  "Protobuf import retained",
			suggest:  "Verify the protobuf types are compatible with Velocity SDK types",
		},
		{
			name:     "proto-message-method",
			pattern:  regexp.MustCompile(`\.ProtoReflect\(\)`),
			category: "protobuf",
			severity: "warning",
			message:  "ProtoReflect() call found - Velocity SDK types are not protobuf messages",
			suggest:  "Use json.Marshal/Unmarshal instead of protojson for Velocity SDK types",
		},
		{
			name:     "grpc-client-call",
			pattern:  regexp.MustCompile(`grpc\.(NewServer|NewClient|Dial)\b`),
			category: "grpc",
			severity: "warning",
			message:  "gRPC server/client creation found",
			suggest:  "If this is for Temporal server communication, use Velocity client API instead",
		},
		{
			name:     "status-error",
			pattern:  regexp.MustCompile(`status\.(Error|Errorf|Code|Convert)\b`),
			category: "grpc",
			severity: "info",
			message:  "gRPC status usage retained",
			suggest:  "This is fine if it's for a gRPC service within the project",
		},
		{
			name:     "temporal-ref",
			pattern:  regexp.MustCompile(`\btemporal\.[A-Z]\w*`),
			category: "type",
			severity: "error",
			message:  "Unmigrated temporal.* reference",
			suggest:  "Replace with velocity.* equivalent",
		},
		{
			name:     "enumspb-ref",
			pattern:  regexp.MustCompile(`\benumspb\.\w+`),
			category: "type",
			severity: "info",
			message:  "enumspb.* reference retained (original protobuf alias kept)",
			suggest:  "This is expected - go.temporal.io/api imports are kept as-is for protobuf compatibility",
		},
		{
			name:     "commonpb-ref",
			pattern:  regexp.MustCompile(`\bcommonpb\.\w+`),
			category: "type",
			severity: "info",
			message:  "commonpb.* reference retained (original protobuf alias kept)",
			suggest:  "This is expected - go.temporal.io/api imports are kept as-is for protobuf compatibility",
		},
		{
			name:     "namespacev1-ref",
			pattern:  regexp.MustCompile(`\bnamespacev1\.\w+`),
			category: "type",
			severity: "info",
			message:  "namespacev1.* reference retained (original protobuf alias kept)",
			suggest:  "This is expected - go.temporal.io/api imports are kept as-is for protobuf compatibility",
		},
		{
			name:     "historypb-ref",
			pattern:  regexp.MustCompile(`\bhistorypb\.\w+`),
			category: "type",
			severity: "info",
			message:  "historypb.* reference retained (original protobuf alias kept)",
			suggest:  "This is expected - go.temporal.io/api imports are kept as-is for protobuf compatibility",
		},
		{
			name:     "protojson-ref",
			pattern:  regexp.MustCompile(`\bprotojson\.\w+`),
			category: "protobuf",
			severity: "info",
			message:  "protojson reference retained (works with Velocity protobuf type aliases)",
			suggest:  "This is fine - protojson works with Velocity SDK protobuf type aliases",
		},
		{
			name:     "setpgid",
			pattern:  regexp.MustCompile(`Setpgid:\s*true`),
			category: "platform",
			severity: "warning",
			message:  "Unix-only Setpgid found (may not compile on Windows)",
			suggest:  "Use cross-platform process group management",
		},
	}

	for _, file := range files {
		// Skip .pb.go files (protobuf generated)
		if strings.HasSuffix(file, ".pb.go") {
			continue
		}

		data, err := os.ReadFile(file)
		if err != nil {
			continue
		}
		content := string(data)
		lines := strings.Split(content, "\n")

		relPath, _ := filepath.Rel(outputDir, file)

		for lineNum, line := range lines {
			// Skip comments
			trimmed := strings.TrimSpace(line)
			if strings.HasPrefix(trimmed, "//") || strings.HasPrefix(trimmed, "/*") {
				continue
			}

			for _, check := range checks {
				if check.pattern.MatchString(line) {
					item := InterventionItem{
						File:       relPath,
						Line:       lineNum + 1,
						Category:   check.category,
						Severity:   check.severity,
						Message:    check.message,
						Suggestion: check.suggest,
					}
					report.Items = append(report.Items, item)
					switch check.severity {
					case "error":
						report.TotalErrors++
					case "warning":
						report.TotalWarns++
					default:
						report.TotalInfo++
					}
				}
			}
		}
	}

	return report, nil
}

// FormatInterventionReport formats the report for console output.
func FormatInterventionReport(report *InterventionReport) string {
	if len(report.Items) == 0 {
		return "\n✓ Migration completed cleanly — no manual intervention needed.\n"
	}

	var b strings.Builder
	b.WriteString("\n")
	b.WriteString("═══════════════════════════════════════════════════════════════\n")
	b.WriteString("  MIGRATION INTERVENTION REPORT\n")
	b.WriteString("═══════════════════════════════════════════════════════════════\n")
	b.WriteString(fmt.Sprintf("  Errors: %d  |  Warnings: %d  |  Info: %d\n",
		report.TotalErrors, report.TotalWarns, report.TotalInfo))
	b.WriteString("═══════════════════════════════════════════════════════════════\n\n")

	// Group by category
	categories := map[string][]InterventionItem{}
	for _, item := range report.Items {
		categories[item.Category] = append(categories[item.Category], item)
	}

	categoryOrder := []string{"import", "type", "api", "grpc", "protobuf", "platform"}
	categoryLabels := map[string]string{
		"import":   "Import Issues",
		"type":     "Type Reference Issues",
		"api":      "API Compatibility Issues",
		"grpc":     "gRPC/Transport Issues",
		"protobuf": "Protobuf Issues",
		"platform": "Platform Compatibility Issues",
	}

	for _, cat := range categoryOrder {
		items, ok := categories[cat]
		if !ok || len(items) == 0 {
			continue
		}
		label := categoryLabels[cat]
		if label == "" {
			label = cat
		}
		b.WriteString(fmt.Sprintf("── %s (%d issues) ──\n", label, len(items)))

		// Deduplicate by file+message
		seen := map[string]bool{}
		for _, item := range items {
			key := fmt.Sprintf("%s:%d:%s", item.File, item.Line, item.Message)
			if seen[key] {
				continue
			}
			seen[key] = true

			icon := "ℹ"
			switch item.Severity {
			case "error":
				icon = "✗"
			case "warning":
				icon = "⚠"
			}
			b.WriteString(fmt.Sprintf("  %s %s:%d — %s\n", icon, item.File, item.Line, item.Message))
			b.WriteString(fmt.Sprintf("    → %s\n", item.Suggestion))
		}
		b.WriteString("\n")
	}

	// Summary
	b.WriteString("───────────────────────────────────────────────────────────────\n")
	if report.TotalErrors > 0 {
		b.WriteString(fmt.Sprintf("  ⚡ %d error(s) MUST be fixed for compilation.\n", report.TotalErrors))
	}
	if report.TotalWarns > 0 {
		b.WriteString(fmt.Sprintf("  ⚠  %d warning(s) should be reviewed.\n", report.TotalWarns))
	}
	if report.TotalErrors == 0 && report.TotalWarns == 0 {
		b.WriteString("  ✓ Only informational notes — migration is likely complete.\n")
	}
	b.WriteString("───────────────────────────────────────────────────────────────\n")

	return b.String()
}
