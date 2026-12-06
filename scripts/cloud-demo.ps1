# Guided live demo based on cloud demo(exam).txt.
# Run from the nidh-pipeline project root with:
# powershell -ExecutionPolicy Bypass -File .\scripts\cloud-demo.ps1
# The script changes to the project root before running Docker commands.

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path $PSScriptRoot -Parent
Set-Location $ProjectRoot

function Invoke-Checked([string]$Description, [scriptblock]$Command) {
    Write-Host "`n=== $Description ===" -ForegroundColor Cyan
    & $Command
    if ($LASTEXITCODE -ne 0) {
        throw "$Description failed with exit code $LASTEXITCODE"
    }
}

Write-Host "NIDH live demo. Keep http://localhost:8090 open." -ForegroundColor Green
Write-Host "The load is synthetic. Reset archives earlier result logs and clears experiment tables."

Invoke-Checked "Start the stack" { docker compose up -d }
Invoke-Checked "Rebuild dashboard and read API" { docker compose up -d --build dashboard read-1 read-2 }
Invoke-Checked "Show running services" { docker compose ps }

$confirm = Read-Host "Open localhost:8090, select analyst_1 to see national totals, then press Enter to reset and begin. Type Q to stop"
if ($confirm -eq "Q") { return }

Invoke-Checked "Reset experiment data and archive old result files" {
    powershell -ExecutionPolicy Bypass -File .\scripts\reset.ps1
}

Write-Host "`nStarting a synthetic custom load at 61 records per second for 150 seconds." -ForegroundColor Green
$generatorJob = Start-Job -ArgumentList $ProjectRoot -ScriptBlock {
    param($Root)
    Set-Location $Root
    docker compose run --rm generator --profile custom --rate 61 --duration 150 2>&1 |
        Tee-Object -FilePath .\results\cloud_demo_generator.log
    if ($LASTEXITCODE -ne 0) { throw "Generator exited with code $LASTEXITCODE" }
}

Start-Sleep -Seconds 5
Write-Host "`nDuring the load, view the live metrics at localhost:8090." -ForegroundColor Yellow
Write-Host "The broker test starts now. The fault script prints the Redpanda status table."
& powershell -ExecutionPolicy Bypass -File .\scripts\fault.ps1 -F 2 -Seconds 40 2>&1 |
    Tee-Object -FilePath .\docs\m4-experiments\cloud_demo_fault_output.txt
if ($LASTEXITCODE -ne 0) { throw "Broker fault command failed with exit code $LASTEXITCODE" }

Write-Host "`nWaiting for the generator to finish. Do not interrupt it." -ForegroundColor Yellow
Wait-Job $generatorJob | Out-Null
Receive-Job $generatorJob
Remove-Job $generatorJob

Invoke-Checked "Reconcile sent, acknowledged, and stored records" {
    powershell -ExecutionPolicy Bypass -File .\scripts\reconcile.ps1
}

Write-Host "`nLatest mock SMS reminders" -ForegroundColor Cyan
if (Test-Path .\results\sms_mock.log) {
    Get-Content .\results\sms_mock.log -Tail 5
} else {
    Write-Host "No SMS log has been created yet."
}

Write-Host "`nLatest dashboard audit events" -ForegroundColor Cyan
docker exec crdb-1 cockroach sql --insecure -d nidh -e "SELECT ts, action, district_id, outcome FROM audit_log ORDER BY ts DESC LIMIT 5;"

Write-Host "`nDemo finished. Generator and fault output are in results and docs\m4-experiments." -ForegroundColor Green
