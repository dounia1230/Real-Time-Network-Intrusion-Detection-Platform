<#
.SYNOPSIS
    Rejoue Kafka depuis earliest dans deux racines isolées et compare Gold 5 min / 1 min.
.DESCRIPTION
    Laisser les producteurs au repos. Les sorties et checkpoints du pipeline principal sont conservés.
    Préparer le petit échantillon réel du 20/02 si le topic ne contient que des IP synthétiques.
#>
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
$suffix = [guid]::NewGuid().ToString('N')
$baseline = "/lakehouse/replay/${suffix}_5m"
$replayed = "/lakehouse/replay/${suffix}_1m"

foreach ($window in @(300, 60)) {
    $target = if ($window -eq 300) { $baseline } else { $replayed }
    Write-Host "Kafka earliest -> Bronze -> Silver -> Gold, fenêtre $window s, racine $target"
    docker compose --profile gold run --rm --no-deps -e "LAKEHOUSE_ROOT=$target" spark-bronze /app/bronze.py --available-now
    if ($LASTEXITCODE -ne 0) { throw 'Le rejeu Kafka vers Bronze a échoué.' }
    docker compose --profile gold run --rm --no-deps -e "LAKEHOUSE_ROOT=$target" spark-silver /app/silver.py --available-now
    if ($LASTEXITCODE -ne 0) { throw 'La reconstruction Silver a échoué.' }
    docker compose --profile gold run --rm --no-deps -e "LAKEHOUSE_ROOT=$target" spark-gold /app/gold.py --prepare-source
    if ($LASTEXITCODE -ne 0) { throw 'La préparation du CDF a échoué.' }
    docker compose --profile gold run --rm --no-deps -e "LAKEHOUSE_ROOT=$target" spark-gold /app/gold.py --available-now --window-seconds $window
    if ($LASTEXITCODE -ne 0) { throw 'La reconstruction Gold a échoué.' }
}
docker compose --profile gold run --rm --no-deps spark-gold /app/compare_gold_replay.py --baseline-root $baseline --replayed-root $replayed
if ($LASTEXITCODE -ne 0) { throw 'La comparaison Gold 5 min / 1 min a échoué.' }
Write-Host "Baseline : $baseline"
Write-Host "Rejeu 1 min : $replayed"
