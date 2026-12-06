# Clean start before an experiment run.
# Empties the data tables and the cache, and moves the old generator logs into results\archive_<time>
# (nothing is deleted, so earlier evidence is kept). audit_log and gen_state.json are kept.
# Run only when the generator is NOT running.
#   powershell -ExecutionPolicy Bypass -File .\scripts\reset.ps1
Set-Location (Split-Path $PSScriptRoot -Parent)

Write-Host "emptying data tables ..."
docker exec crdb-1 cockroach sql --insecure -d nidh -e "TRUNCATE vaccination_record, district_coverage, reject_store, sensor_reading_agg;"
Write-Host "emptying the Redis cache ..."
docker exec redis redis-cli FLUSHALL

$stamp = Get-Date -Format "yyyyMMdd_HHmmss"
$archive = "results\archive_$stamp"
New-Item -ItemType Directory -Force $archive | Out-Null
foreach ($pattern in "sent.log", "ack.log", "latency.log", "faults.log", "d1.log", "conflicts.log", "readload.log", "rolling.log", "summary_*.txt", "reconcile_*.txt") {
    Get-ChildItem "results\$pattern" -ErrorAction SilentlyContinue | Move-Item -Destination $archive
}
Write-Host "old logs moved to $archive"
docker exec crdb-1 cockroach sql --insecure -d nidh -e "SELECT count(*) AS records_now FROM vaccination_record;"
Write-Host "reset done, ready for a clean run"
