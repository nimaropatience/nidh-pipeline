# Fault injection from the Annex A2 fault menu. Start the load first in another window, e.g.
#   docker compose run --rm generator --profile e1          (F6: use --profile burst)
# wait about 5 minutes, then run for example:
#   powershell -ExecutionPolicy Bypass -File .\scripts\fault.ps1 -F 1
# then keep watching Grafana for 5 minutes (recovery). Every step is written to results\faults.log
# with a timestamp, so detection and recovery times can be read from the log and from Grafana.
param(
    [Parameter(Mandatory = $true)][ValidateRange(1, 6)][int]$F,
    [int]$Seconds = 120          # how long the fault lasts (F4 and F5 must be 2 minutes)
)
Set-Location (Split-Path $PSScriptRoot -Parent)
New-Item -ItemType Directory -Force results | Out-Null

function Stamp($msg) {
    $line = "$(Get-Date -Format o) F$F $msg"
    Write-Host $line
    Add-Content results\faults.log $line
}
function IpOf($name) { docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' $name }

switch ($F) {
    1 {   # hard-stop one database node
        Stamp "START kill crdb-2 (database node)"
        docker kill crdb-2 | Out-Null
        Start-Sleep 15
        docker exec crdb-1 cockroach node status --insecure --host=crdb-1
        Start-Sleep ($Seconds - 15)
        Stamp "END start crdb-2 again"
        docker start crdb-2 | Out-Null
    }
    2 {   # hard-stop one broker
        Stamp "START kill redpanda-2 (broker)"
        docker kill redpanda-2 | Out-Null
        Start-Sleep 15
        docker exec redpanda-1 rpk cluster health
        Start-Sleep ($Seconds - 15)
        Stamp "END start redpanda-2 again"
        docker start redpanda-2 | Out-Null
    }
    3 {   # kill the processor in the middle of a batch
        Stamp "START kill processor (mid-batch)"
        docker kill processor | Out-Null
        Start-Sleep 30
        Stamp "END start processor again"
        docker start processor | Out-Null
    }
    4 {   # 500 ms delay and 5% loss, only on traffic from the processor to the database nodes
        Stamp "START add 500ms delay + 5% loss processor -> database"
        docker exec processor tc qdisc add dev eth0 root handle 1: prio
        docker exec processor tc qdisc add dev eth0 parent 1:3 handle 30: netem delay 500ms loss 5%
        foreach ($db in "crdb-1", "crdb-2", "crdb-3") {
            $ip = IpOf $db
            docker exec processor tc filter add dev eth0 protocol ip parent 1:0 prio 1 u32 match ip dst "$ip/32" flowid 1:3
        }
        Start-Sleep $Seconds
        Stamp "END remove delay and loss"
        docker exec processor tc qdisc del dev eth0 root
    }
    5 {   # cut one database node off from the others (network partition)
        $net = docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}' crdb-3
        Stamp "START disconnect crdb-3 from network $net (partition)"
        docker network disconnect $net crdb-3
        Start-Sleep 15
        docker exec crdb-1 cockroach node status --insecure --host=crdb-1
        Start-Sleep ($Seconds - 15)
        Stamp "END reconnect crdb-3"
        docker network connect --alias crdb-3 $net crdb-3
    }
    6 {   # restart the ingestion API during a burst
        Stamp "START restart api-1 (ingestion API)"
        docker restart api-1 | Out-Null
        Stamp "END api-1 restarted"
    }
}
Stamp "fault over: keep the load running and watch recovery for 5 minutes, then run reconcile.ps1"
