# Durability test D1 (Annex C): send a batch, and as soon as the 200 OK arrives, hard-kill the API that
# answered (api-1) and one broker (redpanda-1, 2, 3 in turn). Restart them and check that the record
# is in the database. Repeated 20 times. Results go to results\d1.log.
# The processor must be running. Do not run the generator at the same time.
#   powershell -ExecutionPolicy Bypass -File .\scripts\d1.ps1
param([int]$Times = 20)
Set-Location (Split-Path $PSScriptRoot -Parent)
New-Item -ItemType Directory -Force results | Out-Null

function WaitHealthy($name) {
    for ($s = 0; $s -lt 90; $s += 2) {
        $h = docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' $name
        if ($h -eq "healthy" -or $h -eq "running") { return }
        Start-Sleep 2
    }
}
function WaitApi {
    for ($s = 0; $s -lt 60; $s += 2) {
        try { Invoke-RestMethod http://localhost:8001/health -TimeoutSec 2 | Out-Null; return } catch { Start-Sleep 2 }
    }
}

$present = 0
for ($i = 1; $i -le $Times; $i++) {
    $id = [guid]::NewGuid().ToString()
    $child = "SYN-9{0:D9}" -f (Get-Random -Maximum 999999999)
    $now = (Get-Date).ToUniversalTime().ToString("o")
    $record = @{ record_id = $id; child_id = $child; facility_id = "F0002"; district_id = "D002";
                 vaccine_code = "BCG"; dose_no = 1; batch_no = "SYN-BATCH-D1"; device_id = "SYN-TAB-D1";
                 administered_at = $now; device_ts = $now; payload = ("x" * 700) }
    $body = @{ device_id = "SYN-TAB-D1"; facility_id = "F0002"; records = @($record) } | ConvertTo-Json -Depth 5
    $broker = "redpanda-" + ((($i - 1) % 3) + 1)

    Add-Content results\sent.log "$now,$id"
    try {
        Invoke-RestMethod -Method Post -Uri http://localhost:8001/v1/sync -Body $body -ContentType "application/json" `
            -Headers @{ Authorization = "Bearer mock-device-token" } -TimeoutSec 20 | Out-Null
    } catch {
        Add-Content results\d1.log "$i,$id,no-ack,skipped"
        Write-Host "run $i : no ACK ($($_.Exception.Message)), skipped"
        Start-Sleep 3
        continue
    }
    Add-Content results\ack.log "$((Get-Date).ToUniversalTime().ToString('o')),$id"

    docker kill api-1 $broker | Out-Null           # hard kill straight after the ACK
    docker start api-1 $broker | Out-Null
    WaitHealthy $broker
    WaitApi

    $found = $false
    for ($s = 0; $s -lt 60; $s += 3) {
        $out = docker exec crdb-1 cockroach sql --insecure -d nidh --format=csv -e "SELECT count(*) FROM vaccination_record WHERE record_id = '$id';"
        if (($out | Select-Object -Last 1).Trim() -eq "1") { $found = $true; break }
        Start-Sleep 3
    }
    if ($found) { $present++ }
    $result = if ($found) { "present" } else { "MISSING" }
    Add-Content results\d1.log "$i,$id,killed api-1+$broker,$result"
    Write-Host "run $i : killed api-1 and $broker after ACK -> record $result"
}
$summary = "D1 result: $present of $Times acknowledged records present after the kill"
Add-Content results\d1.log $summary
Write-Host $summary
