$wt = "C:\Users\visse\.copilot\repos\copilot-worktrees\Velocity-workflow\unitbuilds-vigilant-lamp"
$engineDir = "$wt\velocity-workflow-engine\src"

# === Fix sdk_devtools.rs ===
$file = "$engineDir\sdk_devtools.rs"
$c = [System.IO.File]::ReadAllText($file)

# Fix impl blocks that still use old names
$c = $c.Replace("impl LoggingInterceptor {", "impl StepLoggingInterceptor {")
$c = $c.Replace("impl TracingInterceptor {", "impl StepTracingInterceptor {")
$c = $c.Replace("impl RateLimitInterceptor {", "impl StepRateLimitInterceptor {")

# Fix ReplayResult struct literal (was renamed to WorkflowReplayResult but the constructor still says ReplayResult)
$c = $c.Replace("        ReplayResult {", "        WorkflowReplayResult {")

[System.IO.File]::WriteAllText($file, $c)
Write-Host "Fixed sdk_devtools.rs impl blocks and struct literal"

# === Fix lib.rs ===
$lib = "$engineDir\lib.rs"
$l = [System.IO.File]::ReadAllText($lib)

# 1. Fix sdk_devtools export: alias InterceptorChain as StepInterceptorChain to avoid collision with rpc_framework
$l = $l.Replace(
    "pub use sdk_devtools::{`r`n    InterceptorChain, InterceptContext, InterceptPhase, InterceptAction, Interceptor,",
    "pub use sdk_devtools::{`r`n    InterceptorChain as StepInterceptorChain, InterceptContext, InterceptPhase, InterceptAction, Interceptor,"
)

# 2. Fix replay import: WorkflowReplayResult -> ReplayResult (the replay module has its own ReplayResult)
$l = $l.Replace(
    "    WorkflowReplayResult, ReplayTimerState, ReplayTimerStatus,",
    "    ReplayResult, ReplayTimerState, ReplayTimerStatus,"
)

# 3. Fix frontend_service import: StepRateLimitInterceptor -> RateLimitInterceptor
$l = $l.Replace(
    "FrontendService, FrontendStats, HandlerError, InterceptorError, StepRateLimitInterceptor,",
    "FrontendService, FrontendStats, HandlerError, InterceptorError, RateLimitInterceptor,"
)

# 4. Fix client_sdk import: StepLoggingInterceptor -> LoggingInterceptor
$l = $l.Replace(
    "HistoryEventEntry, StepLoggingInterceptor, MetricsInterceptor, NamespaceClient,",
    "HistoryEventEntry, LoggingInterceptor, MetricsInterceptor, NamespaceClient,"
)

# 5. Fix client_sdk import: StepTracingInterceptor -> TracingInterceptor
$l = $l.Replace(
    "StartWorkflowOptions, TlsConfig, StepTracingInterceptor, WorkflowClient, WorkflowDescription,",
    "StartWorkflowOptions, TlsConfig, TracingInterceptor, WorkflowClient, WorkflowDescription,"
)

# 6. Fix rpc_framework import: InterceptorChain -> alias it since sdk_devtools already exports InterceptorChain
# The rpc_framework InterceptorChain should be aliased
$l = $l.Replace(
    "ConnectionManagerStats, ConnectionState, InterceptorChain, KeepAliveConfig,",
    "ConnectionManagerStats, ConnectionState, InterceptorChain as RpcInterceptorChain, KeepAliveConfig,"
)

[System.IO.File]::WriteAllText($lib, $l)
Write-Host "Fixed lib.rs imports"
Write-Host "Done!"
