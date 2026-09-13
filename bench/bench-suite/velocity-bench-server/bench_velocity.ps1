# Velocity HTTP Benchmark Script (PowerShell)
# Benchmarks the echo endpoint with WAL durability

Write-Host "=== Velocity HTTP Benchmark (with WAL Durability) ==="
Write-Host ""
Write-Host "JSON-RPC over HTTP with Velocity workflow engine"
Write-Host "Full WAL durability (start_workflow -> sync_wal -> complete_workflow -> sync_wal)"
Write-Host ""

$url = "http://localhost:7234/bench/echo"
$body = '{"input": "test payload for benchmark"}'
$headers = @{ "Content-Type" = "application/json" }

# Warmup
Write-Host "Warming up..."
for ($i = 0; $i -lt 10; $i++) {
    $null = Invoke-RestMethod -Uri $url -Method Post -Body $body -ContentType "application/json"
}

# Benchmark echo (100 iterations)
Write-Host "Benchmarking /bench/echo (100 iterations)..."
$latencies = @()
$success = 0

for ($i = 0; $i -lt 100; $i++) {
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    try {
        $result = Invoke-RestMethod -Uri $url -Method Post -Body $body -ContentType "application/json"
        $sw.Stop()
        $latencies += $sw.ElapsedMilliseconds
        $success++
    } catch {
        $sw.Stop()
    }
}

# Statistics
$sorted = $latencies | Sort-Object
$p50 = $sorted[50]
$p99 = $sorted[99]
$mean = ($latencies | Measure-Object -Average).Average
$totalMs = ($latencies | Measure-Object -Sum).Sum
$opsPerSec = [math]::Round(100 * 1000 / $totalMs)

Write-Host "  p50: ${p50}ms"
Write-Host "  p99: ${p99}ms"
Write-Host "  mean: $([math]::Round($mean, 2))ms"
Write-Host "  throughput: ${opsPerSec} ops/s"
Write-Host "  success: ${success}/100"
Write-Host ""
Write-Host "Benchmark complete!"
Write-Host ""
Write-Host "Key insight: Velocity HTTP has JSON serialization + HTTP overhead + WAL fsync."
Write-Host "Each request goes through: start_workflow -> sync_wal -> complete_workflow -> sync_wal"
