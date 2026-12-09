<#
.SYNOPSIS
    Tests Gold isolés, reprise du checkpoint et contrôle des données réelles.
#>
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
$running = docker compose --profile gold ps --status running -q spark-gold
if ($LASTEXITCODE -ne 0) { throw "Impossible de vérifier l'état de Gold." }
if ($running) { throw 'Arrêter Gold avant le test : docker compose --profile gold stop spark-gold' }
docker compose --profile gold run --rm --no-deps spark-gold /app/tests/test_gold.py
if ($LASTEXITCODE -ne 0) { throw "Les tests d'intégration Gold ont échoué." }
for ($pass = 1; $pass -le 2; $pass++) {
    docker compose --profile gold run --rm --no-deps spark-gold /app/gold.py --available-now
    if ($LASTEXITCODE -ne 0) { throw "La reprise Gold a échoué au passage $pass." }
}
docker compose --profile gold run --rm --no-deps spark-gold /app/check_gold.py
if ($LASTEXITCODE -ne 0) { throw 'Le contrôle Gold a échoué.' }
Write-Host 'OK : tests Gold, reprises et contrôle des données réussis.' -ForegroundColor Green
Write-Host 'Relancer le streaming : docker compose --profile gold up -d spark-gold'
