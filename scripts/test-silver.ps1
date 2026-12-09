<#
.SYNOPSIS
    Tests Spark/Delta/GX isolés, puis deux reprises Silver et contrôle des tables réelles.
.DESCRIPTION
    Les producteurs doivent être au repos et Bronze doit avoir rattrapé Kafka.
    Arrêter le writer Silver continu avant le test ; aucun checkpoint n'est supprimé.
#>
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
$running = docker compose --profile silver ps --status running -q spark-silver
if ($LASTEXITCODE -ne 0) { throw "Impossible de vérifier l'état de Silver." }
if ($running) { throw 'Arrêter Silver avant le test : docker compose --profile silver stop spark-silver' }

docker compose --profile silver run --rm --no-deps spark-silver /app/tests/test_silver.py
if ($LASTEXITCODE -ne 0) { throw "Les tests d'intégration Silver ont échoué." }
for ($pass = 1; $pass -le 2; $pass++) {
    docker compose --profile silver run --rm --no-deps spark-silver /app/silver.py --available-now
    if ($LASTEXITCODE -ne 0) { throw "La reprise Silver a échoué au passage $pass." }
}
docker compose --profile silver run --rm --no-deps spark-silver /app/check_silver.py
if ($LASTEXITCODE -ne 0) { throw 'Le contrôle des tables Silver a échoué.' }
Write-Host 'OK : tests Silver, reprises et contrôle des données réussis.' -ForegroundColor Green
Write-Host 'Relancer le streaming : docker compose --profile silver up -d spark-silver'
