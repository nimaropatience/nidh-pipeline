# Annex C check: waits until consumer lag is 0, then compares sent.log and ack.log with the database.
#   powershell -ExecutionPolicy Bypass -File .\scripts\reconcile.ps1
Set-Location (Split-Path $PSScriptRoot -Parent)
docker compose run --rm --entrypoint python generator -m generator.reconcile
