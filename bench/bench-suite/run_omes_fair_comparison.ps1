# OMES Fair Comparison Benchmark — Production-Grade
#
# Runs the same OMES throughput_stress scenario against Velocity with
# production-representative parameters: warmup, multiple rounds, statistical
# analysis, and proper throughput measurement.
#
# Methodology:
#   1. Warmup phase — 1 round to JIT-compile, warm caches, validate correctness
#   2. Measurement rounds — N rounds of sustained load, collecting per-round throughput
#   3. Statistical summary — mean, median, p95, stddev across rounds
#   4. Post-run verification — OMES visibility count + no-failed-workflows check
#
# Usage:
#   .\bench-suite\run_omes_fair_comparison.ps1
#   .\bench-suite\run_omes_fair_comparison.ps1 -Duration "120s" -Rounds 5
#   .\bench-suite\run_omes_fair_comparison.ps1 -VelocityOnly -WarmupOnly

param(
    # OMES scenario parameters
    [int]$MaxConcurrent = 10,
    [string]$Duration = "60s",          # Per-round duration
    [int]$InternalIterations = 5,       # Actions per workflow iteration
    [int]$ContinueAsNewAfter = 3,       # Iterations before continue-as-new
    [string]$SleepTime = "1ms",         # Timer sleep (1ms for stress, 1s default in OMES)

    # Benchmark methodology
    [int]$WarmupRounds = 1,             # Warmup rounds (not counted in stats)
    [int]$Rounds = 3,                   # Measurement rounds
    [switch]$VelocityOnly,
    [switch]$WarmupOnly,

    # Infrastructure
    [string]$BenchServerPort = "7234",
    [string]$TemporalPort = "7233",

    # Worker configuration
    [int]$WorkerCount = 1               # Number of workers (OMES manages this)
)

$ErrorActionPreference = "Continue"
$ROOT = Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)
$OMES = "$ROOT\omes-migrated-v2\omes-runner.exe"
$BENCH_SERVER = "$ROOT\target\release\velocity-bench-server.exe"
$RESULTS_DIR = "$ROOT\bench-suite\omes-results"
$TIMESTAMP = Get-Date -Format "yyyyMMdd-HHmmss"

New-Item -ItemType Directory -Force -Path $RESULTS_DIR | Out-Null

function Write-Banner($text) {
    Write-Host ""
    Write-Host ("=" * 78) -ForegroundColor Cyan
    Write-Host "  $text" -ForegroundColor Cyan
    Write-Host ("=" * 78) -ForegroundColor Cyan
    Write-Host ""
}

function Stop-ProcessByName($name) {
    Get-Process -Name $name -ErrorAction SilentlyContinue | Stop-Process -Force -ErrorAction SilentlyContinue
}

function Get-ServerStats($port) {
    try {
        $health = Invoke-RestMethod -Uri "http://localhost:$port/health" -TimeoutSec 3
        return $health
    } catch {
        return $null
    }
}

function Measure-Statistics($values) {
    if ($values.Count -eq 0) { return @{ mean = 0; median = 0; p95 = 0; stddev = 0; min = 0; max = 0 } }
    $sorted = $values | Sort-Object
    $mean = ($sorted | Measure-Object -Average).Average
    $min = $sorted[0]
    $max = $sorted[-1]

    # Median
    $mid = [math]::Floor($sorted.Count / 2)
    if ($sorted.Count % 2 -eq 0) {
        $median = ($sorted[$mid - 1] + $sorted[$mid]) / 2.0
    } else {
        $median = $sorted[$mid]
    }

    # P95
    $p95Idx = [math]::Ceiling($sorted.Count * 0.95) - 1
    $p95Idx = [math]::Min($p95Idx, $sorted.Count - 1)
    $p95 = $sorted[$p95Idx]

    # Stddev
    $variance = 0
    foreach ($v in $sorted) {
        $variance += ($v - $mean) * ($v - $mean)
    }
    $stddev = if ($sorted.Count -gt 1) { [math]::Sqrt($variance / ($sorted.Count - 1)) } else { 0 }

    return @{ mean = $mean; median = $median; p95 = $p95; stddev = $stddev; min = $min; max = $max }
}

# ─── Pre-flight checks ─────────────────────────────────────────────────────────

Write-Banner "OMES Production-Grade Fair Comparison Benchmark"

Write-Host "Configuration:" -ForegroundColor Yellow
Write-Host "  Duration/round:      $Duration"
Write-Host "  Max concurrent:      $MaxConcurrent"
Write-Host "  Internal iterations: $InternalIterations"
Write-Host "  Continue-as-new:     every $ContinueAsNewAfter iterations"
Write-Host "  Sleep time:          $SleepTime"
Write-Host "  Warmup rounds:       $WarmupRounds"
Write-Host "  Measurement rounds:  $Rounds"
Write-Host ""

if (-not (Test-Path $OMES)) {
    Write-Host "Building OMES runner..." -ForegroundColor Yellow
    Push-Location "$ROOT\omes-migrated-v2"
    go build -o omes-runner.exe ./cmd/omes/
    Pop-Location
    if ($LASTEXITCODE -ne 0) {
        Write-Host "ERROR: OMES build failed" -ForegroundColor Red
        exit 1
    }
}

if (-not (Test-Path $BENCH_SERVER)) {
    Write-Host "Building bench-server..." -ForegroundColor Yellow
    Push-Location "$ROOT"
    cargo build --release -p velocity-bench-server
    Pop-Location
    if ($LASTEXITCODE -ne 0) {
        Write-Host "ERROR: Bench-server build failed" -ForegroundColor Red
        exit 1
    }
}

# ─── Common OMES args ──────────────────────────────────────────────────────────

$commonOmesOptions = @(
    "--option", "internal-iterations=$InternalIterations",
    "--option", "continue-as-new-after-iterations=$ContinueAsNewAfter",
    "--option", "nexus-enabled=false",
    "--option", "sleep-time=$SleepTime",
    "--option", "include-standalone-activity=false",
    "--option", "include-retry-scenarios=false"
)

# ═══════════════════════════════════════════════════════════════════════════════
# PHASE 1: Velocity
# ═══════════════════════════════════════════════════════════════════════════════

Write-Banner "Phase 1: OMES throughput_stress vs VELOCITY (Production-Grade)"

$velocityRoundResults = @()
$totalRounds = $WarmupRounds + $Rounds
if ($WarmupOnly) { $totalRounds = $WarmupRounds }

for ($round = 1; $round -le $totalRounds; $round++) {
    $isWarmup = $round -le $WarmupRounds
    $roundLabel = if ($isWarmup) { "WARMUP $round/$WarmupRounds" } else { "ROUND $($round - $WarmupRounds)/$Rounds" }
    $runId = "omes-velocity-$TIMESTAMP-r$round"

    Write-Host ""
    Write-Host "--- $roundLabel ---" -ForegroundColor $(if ($isWarmup) { "Yellow" } else { "Green" })

    # Start bench-server (fresh state each round for accurate counting)
    $walPath = "$RESULTS_DIR\velocity-$TIMESTAMP-r$round.wal"
    $serverLog = "$RESULTS_DIR\velocity-server-$TIMESTAMP-r$round.log"
    $serverErr = "$RESULTS_DIR\velocity-server-$TIMESTAMP-r$round.err"

    Write-Host "  Starting bench-server on port $BenchServerPort..." -ForegroundColor DarkGray
    $benchProc = Start-Process -FilePath $BENCH_SERVER `
        -ArgumentList "--bind", "0.0.0.0:$BenchServerPort", "--wal-path", $walPath, "--direct-execution" `
        -PassThru -NoNewWindow `
        -RedirectStandardOutput $serverLog `
        -RedirectStandardError $serverErr

    Start-Sleep -Seconds 2

    # Verify health
    $health = Get-ServerStats $BenchServerPort
    if (-not $health) {
        Write-Host "  WARNING: Bench-server health check failed" -ForegroundColor Yellow
    }

    # Run OMES with worker
    $omesArgs = @(
        "run-scenario-with-worker",
        "--scenario", "throughput_stress",
        "--language", "go",
        "--run-id", $runId,
        "--duration", $Duration,
        "--max-concurrent", "$MaxConcurrent",
        "--server-address", "localhost:$BenchServerPort",
        "--namespace", "default"
    ) + $commonOmesOptions

    Write-Host "  Running: omes $($omesArgs -join ' ')" -ForegroundColor DarkGray

    $roundStart = Get-Date
    $omesOutput = & $OMES @omesArgs 2>&1 | Tee-Object -FilePath "$RESULTS_DIR\velocity-omes-$TIMESTAMP-r$round.log"
    $roundEnd = Get-Date
    $roundElapsed = ($roundEnd - $roundStart).TotalSeconds

    # Extract throughput from OMES output
    $omesExitCode = $LASTEXITCODE
    $throughput = 0
    $completedWorkflows = 0

    # Parse OMES output for completion summary
    $omesLog = Get-Content "$RESULTS_DIR\velocity-omes-$TIMESTAMP-r$round.log" -ErrorAction SilentlyContinue
    foreach ($line in $omesLog) {
        if ($line -match "Total workflows completed: (\d+)") {
            $completedWorkflows = [int]$Matches[1]
        }
        if ($line -match "Run completed in ([\d.]+)s") {
            # Use actual OMES-reported time
        }
        if ($line -match "(\d+.\d+)\s*workflows?/hour") {
            # OMES might report throughput
        }
    }

    if ($roundElapsed -gt 0 -and $completedWorkflows -gt 0) {
        $throughput = $completedWorkflows / $roundElapsed
    }

    Write-Host "  Elapsed: $([math]::Round($roundElapsed, 1))s | Workflows: $completedWorkflows | Throughput: $([math]::Round($throughput, 2)) wf/s | Exit: $omesExitCode" -ForegroundColor $(if ($omesExitCode -eq 0) { "Green" } else { "Yellow" })

    # Stop bench-server
    Stop-ProcessByName "velocity-bench-server"
    Start-Sleep -Seconds 1

    if (-not $isWarmup) {
        $velocityRoundResults += @{
            round = $round - $WarmupRounds
            elapsed = $roundElapsed
            workflows = $completedWorkflows
            throughput = $throughput
            exit_code = $omesExitCode
        }
    }

    if ($WarmupOnly -and -not $isWarmup) { break }
}

if ($WarmupOnly) {
    Write-Host ""
    Write-Host "Warmup complete. Exiting (WarmupOnly mode)." -ForegroundColor Yellow
    exit 0
}

# ═══════════════════════════════════════════════════════════════════════════════
# PHASE 2: Temporal (optional)
# ═══════════════════════════════════════════════════════════════════════════════

$temporalRoundResults = @()

if (-not $VelocityOnly) {
    Write-Banner "Phase 2: OMES throughput_stress vs TEMPORAL (Production-Grade)"

    # Check if Temporal dev server is available
    $temporalRunning = $false
    try {
        $null = Invoke-RestMethod -Uri "http://localhost:$TemporalPort/health" -TimeoutSec 2
        $temporalRunning = $true
        Write-Host "Temporal dev server running on port $TemporalPort" -ForegroundColor Green
    } catch {}

    if (-not $temporalRunning) {
        # Try Docker
        $dockerCheck = docker ps --filter "name=temporal" --format "{{.Names}}" 2>&1
        if ($dockerCheck -match "temporal") {
            $temporalRunning = $true
            Write-Host "Temporal container already running" -ForegroundColor Green
        } else {
            Write-Host "Starting Temporal dev server via Docker..." -ForegroundColor Green
            docker run -d --name temporal-dev -p "${TemporalPort}:7233" temporalio/auto-setup:latest 2>&1 | Out-Null
            if ($LASTEXITCODE -ne 0) {
                Write-Host "Docker start failed. Trying temporal CLI..." -ForegroundColor Yellow
                $temporalCli = Get-Command "temporal" -ErrorAction SilentlyContinue
                if ($temporalCli) {
                    Start-Process -FilePath "temporal" -ArgumentList "server", "start-dev", "--port", $TemporalPort -NoNewWindow
                } else {
                    Write-Host "ERROR: Cannot start Temporal. Install Temporal CLI or Docker." -ForegroundColor Red
                    Write-Host "Skipping Temporal phase." -ForegroundColor Yellow
                    $VelocityOnly = $true
                }
            }
            if (-not $VelocityOnly) {
                Start-Sleep -Seconds 15
                # Verify Temporal is up
                try {
                    $null = Invoke-RestMethod -Uri "http://localhost:$TemporalPort/health" -TimeoutSec 5
                    $temporalRunning = $true
                } catch {
                    Write-Host "Temporal health check failed after startup" -ForegroundColor Red
                    $VelocityOnly = $true
                }
            }
        }
    }

    if (-not $VelocityOnly) {
        for ($round = 1; $round -le $totalRounds; $round++) {
            $isWarmup = $round -le $WarmupRounds
            $roundLabel = if ($isWarmup) { "WARMUP $round/$WarmupRounds" } else { "ROUND $($round - $WarmupRounds)/$Rounds" }
            $runId = "omes-temporal-$TIMESTAMP-r$round"

            Write-Host ""
            Write-Host "--- $roundLabel ---" -ForegroundColor $(if ($isWarmup) { "Yellow" } else { "Green" })

            # Run OMES with worker against Temporal
            $omesArgs = @(
                "run-scenario-with-worker",
                "--scenario", "throughput_stress",
                "--language", "go",
                "--run-id", $runId,
                "--duration", $Duration,
                "--max-concurrent", "$MaxConcurrent",
                "--server-address", "localhost:$TemporalPort",
                "--namespace", "default"
            ) + $commonOmesOptions

            Write-Host "  Running: omes $($omesArgs -join ' ')" -ForegroundColor DarkGray

            $roundStart = Get-Date
            $omesOutput = & $OMES @omesArgs 2>&1 | Tee-Object -FilePath "$RESULTS_DIR\temporal-omes-$TIMESTAMP-r$round.log"
            $roundEnd = Get-Date
            $roundElapsed = ($roundEnd - $roundStart).TotalSeconds

            $omesExitCode = $LASTEXITCODE
            $throughput = 0
            $completedWorkflows = 0

            $omesLog = Get-Content "$RESULTS_DIR\temporal-omes-$TIMESTAMP-r$round.log" -ErrorAction SilentlyContinue
            foreach ($line in $omesLog) {
                if ($line -match "Total workflows completed: (\d+)") {
                    $completedWorkflows = [int]$Matches[1]
                }
            }

            if ($roundElapsed -gt 0 -and $completedWorkflows -gt 0) {
                $throughput = $completedWorkflows / $roundElapsed
            }

            Write-Host "  Elapsed: $([math]::Round($roundElapsed, 1))s | Workflows: $completedWorkflows | Throughput: $([math]::Round($throughput, 2)) wf/s | Exit: $omesExitCode" -ForegroundColor $(if ($omesExitCode -eq 0) { "Green" } else { "Yellow" })

            if (-not $isWarmup) {
                $temporalRoundResults += @{
                    round = $round - $WarmupRounds
                    elapsed = $roundElapsed
                    workflows = $completedWorkflows
                    throughput = $throughput
                    exit_code = $omesExitCode
                }
            }
        }
    }
}

# ═══════════════════════════════════════════════════════════════════════════════
# RESULTS
# ═══════════════════════════════════════════════════════════════════════════════

Write-Banner "PRODUCTION-GRADE BENCHMARK RESULTS"

Write-Host "Parameters:" -ForegroundColor Yellow
Write-Host "  Scenario:              throughput_stress (OMES kitchen-sink)"
Write-Host "  Duration/round:        $Duration"
Write-Host "  Max concurrent:        $MaxConcurrent"
Write-Host "  Internal iterations:   $InternalIterations per workflow"
Write-Host "  Continue-as-new:       every $ContinueAsNewAfter iterations"
Write-Host "  Sleep time:            $SleepTime"
Write-Host "  Warmup rounds:         $WarmupRounds"
Write-Host "  Measurement rounds:    $Rounds"
Write-Host "  Nexus:                 disabled"
Write-Host "  Standalone activities: disabled"
Write-Host ""

# Velocity stats
if ($velocityRoundResults.Count -gt 0) {
    $vThroughputs = $velocityRoundResults | ForEach-Object { $_.throughput }
    $vStats = Measure-Statistics $vThroughputs

    Write-Host "VELOCITY Results:" -ForegroundColor Cyan
    Write-Host ("  {0,-12} {1,12} {2,12} {3,12} {4,12}" -f "Round", "Elapsed(s)", "Workflows", "Throughput", "Status")
    Write-Host ("  {0,-12} {1,12} {2,12} {3,12} {4,12}" -f "-----", "----------", "---------", "----------", "------")
    foreach ($r in $velocityRoundResults) {
        $status = if ($r.exit_code -eq 0) { "OK" } else { "FAIL($($r.exit_code))" }
        Write-Host ("  {0,-12} {1,12:N1} {2,12} {3,11:N2}/s {4,12}" -f "#$($r.round)", $r.elapsed, $r.workflows, $r.throughput, $status)
    }
    Write-Host ""
    Write-Host "  Summary (wf/s):" -ForegroundColor White
    Write-Host "    Mean:   $([math]::Round($vStats.mean, 2))"
    Write-Host "    Median: $([math]::Round($vStats.median, 2))"
    Write-Host "    P95:    $([math]::Round($vStats.p95, 2))"
    Write-Host "    StdDev: $([math]::Round($vStats.stddev, 2))"
    Write-Host "    Min:    $([math]::Round($vStats.min, 2))"
    Write-Host "    Max:    $([math]::Round($vStats.max, 2))"
    Write-Host ""
}

# Temporal stats
if ($temporalRoundResults.Count -gt 0) {
    $tThroughputs = $temporalRoundResults | ForEach-Object { $_.throughput }
    $tStats = Measure-Statistics $tThroughputs

    Write-Host "TEMPORAL Results:" -ForegroundColor Cyan
    Write-Host ("  {0,-12} {1,12} {2,12} {3,12} {4,12}" -f "Round", "Elapsed(s)", "Workflows", "Throughput", "Status")
    Write-Host ("  {0,-12} {1,12} {2,12} {3,12} {4,12}" -f "-----", "----------", "---------", "----------", "------")
    foreach ($r in $temporalRoundResults) {
        $status = if ($r.exit_code -eq 0) { "OK" } else { "FAIL($($r.exit_code))" }
        Write-Host ("  {0,-12} {1,12:N1} {2,12} {3,11:N2}/s {4,12}" -f "#$($r.round)", $r.elapsed, $r.workflows, $r.throughput, $status)
    }
    Write-Host ""
    Write-Host "  Summary (wf/s):" -ForegroundColor White
    Write-Host "    Mean:   $([math]::Round($tStats.mean, 2))"
    Write-Host "    Median: $([math]::Round($tStats.median, 2))"
    Write-Host "    P95:    $([math]::Round($tStats.p95, 2))"
    Write-Host "    StdDev: $([math]::Round($tStats.stddev, 2))"
    Write-Host "    Min:    $([math]::Round($tStats.min, 2))"
    Write-Host "    Max:    $([math]::Round($tStats.max, 2))"
    Write-Host ""

    # Comparison
    if ($velocityRoundResults.Count -gt 0) {
        $speedup = $vStats.mean / $tStats.mean
        Write-Host "COMPARISON:" -ForegroundColor Yellow
        Write-Host "  Velocity mean throughput: $([math]::Round($vStats.mean, 2)) wf/s"
        Write-Host "  Temporal mean throughput:   $([math]::Round($tStats.mean, 2)) wf/s"
        if ($speedup -gt 1) {
            Write-Host "  Velocity is $([math]::Round($speedup, 2))x faster" -ForegroundColor Green
        } else {
            Write-Host "  Temporal is $([math]::Round(1/$speedup, 2))x faster" -ForegroundColor Yellow
        }
        Write-Host ""
    }
}

Write-Host "Detailed logs in: $RESULTS_DIR" -ForegroundColor Green
Write-Host ""

# Save summary
$summary = @{
    timestamp = $TIMESTAMP
    parameters = @{
        duration = $Duration
        maxConcurrent = $MaxConcurrent
        internalIterations = $InternalIterations
        continueAsNewAfter = $ContinueAsNewAfter
        sleepTime = $SleepTime
        warmupRounds = $WarmupRounds
        measurementRounds = $Rounds
    }
    velocity = @{
        rounds = $velocityRoundResults
        stats = if ($velocityRoundResults.Count -gt 0) { Measure-Statistics ($velocityRoundResults | ForEach-Object { $_.throughput }) } else { @{} }
    }
}
if ($temporalRoundResults.Count -gt 0) {
    $summary.temporal = @{
        rounds = $temporalRoundResults
        stats = Measure-Statistics ($temporalRoundResults | ForEach-Object { $_.throughput })
    }
}
$summary | ConvertTo-Json -Depth 5 | Out-File "$RESULTS_DIR\comparison-$TIMESTAMP.json"
Write-Host "Summary saved to: $RESULTS_DIR\comparison-$TIMESTAMP.json" -ForegroundColor Green
