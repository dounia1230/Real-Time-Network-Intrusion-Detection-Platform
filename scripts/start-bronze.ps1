<#
.SYNOPSIS
    Prépare l'ingestion puis démarre Kafka -> Delta Lake Bronze.
#>
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)

& (Join-Path $PSScriptRoot 'start-ingestion.ps1')
if ($LASTEXITCODE -ne 0) { throw "Le démarrage de l'ingestion a échoué." }

docker compose --profile lakehouse up -d --build spark-bronze
if ($LASTEXITCODE -ne 0) { throw 'Le démarrage de Spark Bronze a échoué.' }

Write-Host 'Spark lancé. Le premier micro-batch peut prendre quelques dizaines de secondes.'
Write-Host 'Logs : docker compose --profile lakehouse logs -f spark-bronze'
Write-Host 'Interface Spark : http://localhost:4040'
