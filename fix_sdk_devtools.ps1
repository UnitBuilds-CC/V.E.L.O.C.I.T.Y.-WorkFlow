$wt = "C:\Users\visse\.copilot\repos\copilot-worktrees\Velocity-workflow\unitbuilds-vigilant-lamp"
$engineDir = "$wt\velocity-workflow-engine\src"

# Fix sdk_devtools.rs - rename colliding types and fix borrow issue
$file = "$engineDir\sdk_devtools.rs"
$c = [System.IO.File]::ReadAllText($file)

# Rename colliding types
$c = $c.Replace("pub struct LoggingInterceptor", "pub struct StepLoggingInterceptor")
$c = $c.Replace("impl Interceptor for LoggingInterceptor", "impl Interceptor for StepLoggingInterceptor")
$c = $c.Replace("LoggingInterceptor::new()", "StepLoggingInterceptor::new()")
$c = $c.Replace("Box::new(LoggingInterceptor::new())", "Box::new(StepLoggingInterceptor::new())")

$c = $c.Replace("pub struct TracingInterceptor", "pub struct StepTracingInterceptor")
$c = $c.Replace("impl Interceptor for TracingInterceptor", "impl Interceptor for StepTracingInterceptor")
$c = $c.Replace("TracingInterceptor::new()", "StepTracingInterceptor::new()")
$c = $c.Replace("Box::new(TracingInterceptor::new())", "Box::new(StepTracingInterceptor::new())")

$c = $c.Replace("pub struct RateLimitInterceptor", "pub struct StepRateLimitInterceptor")
$c = $c.Replace("impl Interceptor for RateLimitInterceptor", "impl Interceptor for StepRateLimitInterceptor")
$c = $c.Replace("RateLimitInterceptor::new(", "StepRateLimitInterceptor::new(")

# Fix ReplayResult - rename to avoid collision
$c = $c.Replace("pub struct ReplayResult", "pub struct WorkflowReplayResult")
$c = $c.Replace(") -> ReplayResult {", ") -> WorkflowReplayResult {")
$c = $c.Replace(") -> ReplayResult", ") -> WorkflowReplayResult")

# Fix borrow of moved value: mismatches
$c = $c.Replace(
    "success: mismatches.is_empty(),",
    "success: mismatches_copy.is_empty(),"
)
# Need to clone mismatches before moving it into the struct
$old = @'
        ReplayResult {
            events_replayed: events.len() as u32,
            steps_completed,
            mismatches,
            success: mismatches_copy.is_empty(),
        }
'@
$new = @'
        let success = mismatches.is_empty();
        ReplayResult {
            events_replayed: events.len() as u32,
            steps_completed,
            mismatches,
            success,
        }
'@
$c = $c.Replace($old, $new)

# Fix lib.rs exports
$lib = [System.IO.File]::ReadAllText("$engineDir\lib.rs")
$lib = $lib.Replace("LoggingInterceptor,", "StepLoggingInterceptor,")
$lib = $lib.Replace("TracingInterceptor,", "StepTracingInterceptor,")
$lib = $lib.Replace("RateLimitInterceptor,", "StepRateLimitInterceptor,")
$lib = $lib.Replace("ReplayResult,", "WorkflowReplayResult,")
$lib = $lib.Replace("TraceSpan,", "")

[System.IO.File]::WriteAllText($file, $c)
[System.IO.File]::WriteAllText("$engineDir\lib.rs", $lib)
Write-Host "Fixed name collisions"
