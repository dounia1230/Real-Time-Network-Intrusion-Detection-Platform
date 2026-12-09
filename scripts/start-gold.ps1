<#
.SYNOPSIS
    Démarre Gold après préparation du change data feed de Silver.
#>
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
$silver = docker compose --profile silver ps --status running -q spark-silver
if ($LASTEXITCODE -ne 0) { throw "Impossible de vérifier Silver." }
if (-not $silver) {
    & (Join-Path $PSScriptRoot 'start-silver.ps1')
    if ($LASTEXITCODE -ne 0) { throw "Le démarrage de Silver a échoué." }
}
$ready = $false
$deadline = (Get-Date).AddSeconds(300)
while ((Get-Date) -lt $deadline) {
    docker compose --profile silver exec -T spark-silver python3 -c "from pathlib import Path; import sys; sys.exit(0 if (Path('/lakehouse/silver/quality_metrics/_delta_log')).is_dir() else 1)"
    if ($LASTEXITCODE -eq 0) { $ready = $true; break }
    Start-Sleep -Seconds 3
}
if (-not $ready) { throw "Silver n'a pas terminé son premier micro-batch après 300 secondes." }

# Éviter une modification de métadonnées concurrente à un MERGE de Silver.
docker compose --profile silver stop spark-silver
if ($LASTEXITCODE -ne 0) { throw "Impossible d'arrêter temporairement Silver." }
try {
    docker compose --profile gold run --rm --no-deps spark-gold /app/gold.py --prepare-source
    if ($LASTEXITCODE -ne 0) { throw 'La préparation du CDF a échoué.' }
} finally {
    docker compose --profile silver up -d spark-silver
    if ($LASTEXITCODE -ne 0) { throw 'Le redémarrage de Silver a échoué.' }
}
docker compose --profile gold up -d spark-gold
if ($LASTEXITCODE -ne 0) { throw 'Le démarrage de Gold a échoué.' }
Write-Host 'Gold lancé. Logs : docker compose --profile gold logs -f spark-gold'
Write-Host 'Interface Spark Gold : http://localhost:4042'
