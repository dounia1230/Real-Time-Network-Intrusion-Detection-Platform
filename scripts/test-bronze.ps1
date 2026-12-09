<#
.SYNOPSIS
    Vérifie le rattrapage Kafka, puis la reprise depuis les checkpoints sans doublon.
.DESCRIPTION
    Arrêter spark-bronze avant ce test et laisser les producteurs au repos.
    Les données et checkpoints existants sont conservés. Le job utilise le même
    chemin de traitement en mode availableNow (pas de pipeline batch séparé).
#>
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)

$running = docker compose --profile lakehouse ps --status running -q spark-bronze
if ($LASTEXITCODE -ne 0) { throw "Impossible de vérifier l'état de Spark." }
if ($running) {
    throw 'Arrêter le writer avant le test : docker compose --profile lakehouse stop spark-bronze'
}

for ($pass = 1; $pass -le 2; $pass++) {
    Write-Host "Passage $pass : reprise du streaming avec les checkpoints persistants."
    docker compose --profile lakehouse run --rm --no-deps spark-bronze /app/bronze.py --available-now
    if ($LASTEXITCODE -ne 0) { throw "Le traitement Bronze a échoué au passage $pass." }

    docker compose --profile lakehouse run --rm --no-deps spark-bronze /app/check_bronze.py
    if ($LASTEXITCODE -ne 0) { throw "La comparaison Kafka / Bronze a échoué au passage $pass." }
}
Write-Host 'OK : Kafka et Bronze identiques après deux démarrages.' -ForegroundColor Green
Write-Host 'Relancer le streaming : docker compose --profile lakehouse up -d spark-bronze'
