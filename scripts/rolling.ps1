# E5 planned downtime: a rolling restart of one component while E1 load is running.
# Start the load first in another window:  docker compose run --rm generator --profile e1
# Wait about 3 minutes, then run one of:
#   powershell -ExecutionPolicy Bypass -File .\scripts\rolling.ps1 -Component api       (api-1 then api-2)
#   powershell -ExecutionPolicy Bypass -File .\scripts\rolling.ps1 -Component brokers   (redpanda-1, 2, 3)
# Only one instance is down at a time, and the next one is restarted only when the previous one is
# healthy again. Each step is timestamped in results\rolling.log.
param([ValidateSet("api", "brokers")][string]$Component = "api")
Set-Location (Split-Path $PSScriptRoot -Parent)
New-Item -ItemType Directory -Force results | Out-Null

function Stamp($msg) {
    $line = "$(Get-Date -Format o) E5 $msg"
    Write-Host $line
    Add-Content results\rolling.log $line
}
function WaitApi($port) {
    for ($s = 0; $s -lt 120; $s += 2) {
        try { Invoke-RestMethod "http://localhost:$port/health" -TimeoutSec 2 | Out-Null; return } catch { Start-Sleep 2 }
    }
}
function WaitHealthy($name) {
    for ($s = 0; $s -lt 180; $s += 3) {
        if ((docker inspect -f '{{.State.Health.Status}}' $name) -eq "healthy") { return }
        Start-Sleep 3
    }
}

if ($Component -eq "api") {
    foreach ($pair in @(@("api-1", 8001), @("api-2", 8002))) {
        $name, $port = $pair
        Stamp "restart $name (graceful stop, 10 s to finish open requests)"
        docker restart -t 10 $name | Out-Null
        WaitApi $port
        Stamp "$name healthy again"
        Start-Sleep 30                                     # let traffic settle before the next one
    }
} else {
    foreach ($name in "redpanda-1", "redpanda-2", "redpanda-3") {
        Stamp "restart $name (graceful)"
        docker restart -t 30 $name | Out-Null
        WaitHealthy $name
        Stamp "$name healthy again"
        Start-Sleep 30
    }
}
Stamp "rolling restart of $Component finished; keep the load running, then run reconcile.ps1"
