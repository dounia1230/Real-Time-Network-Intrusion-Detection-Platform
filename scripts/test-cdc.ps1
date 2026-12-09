<#
.SYNOPSIS
    Démontre le CDC Debezium : une modification dans PostgreSQL apparaît dans Kafka.

.DESCRIPTION
    1. UPDATE sur la table assets (la criticité de web-01 change à chaque lancement) ;
    2. INSERT d'un nouvel incident dans la table incidents ;
    3. affichage du dernier message des topics soc.public.assets et soc.public.incidents.
    Prérequis : .\scripts\start-ingestion.ps1 a été lancé.

.EXAMPLE
    .\scripts\test-cdc.ps1
#>

Set-Location (Split-Path -Parent $PSScriptRoot)

$KafkaBin = "/kafka/bin"
$TopicAssets = "soc.public.assets"
$TopicIncidents = "soc.public.incidents"

function Write-Step([string]$Message) {
    Write-Host ""
    Write-Host "==> $Message" -ForegroundColor Cyan
}

# Exécute une requête SQL dans la base soc
function Invoke-Sql([string]$Sql) {
    docker compose exec -T postgres psql -U postgres -d soc -v ON_ERROR_STOP=1 -c $Sql
    if ($LASTEXITCODE -ne 0) {
        Write-Host "ERREUR SQL. Le conteneur postgres est-il démarré ?" -ForegroundColor Red
        exit 1
    }
}

# Position de fin du topic = nombre de messages écrits (les topics CDC ont 1 partition)
function Get-EndOffset([string]$Topic) {
    $ligne = docker compose exec -T kafka "$KafkaBin/kafka-get-offsets.sh" --bootstrap-server kafka:9092 --topic $Topic 2>$null |
        Select-Object -First 1
    if (-not $ligne) { return 0 }
    return [long]($ligne.Split(":")[-1])     # format : soc.public.assets:0:12
}

# Lit le message à une position donnée et l'affiche (op, before, after)
function Show-Message([string]$Topic, [long]$Offset) {
    $json = docker compose exec -T kafka "$KafkaBin/kafka-console-consumer.sh" --bootstrap-server kafka:9092 `
        --topic $Topic --partition 0 --offset $Offset --max-messages 1 --timeout-ms 15000 2>$null |
        Select-Object -First 1
    if (-not $json) {
        Write-Host "  aucun message lu sur $Topic" -ForegroundColor Red
        return
    }
    $message = $json | ConvertFrom-Json
    $operations = @{ "c" = "INSERT"; "u" = "UPDATE"; "d" = "DELETE"; "r" = "lecture initiale (snapshot)" }
    Write-Host ""
    Write-Host "--- $Topic (offset $Offset) : op = `"$($message.op)`" ($($operations[$message.op]))" -ForegroundColor Yellow
    # On n'affiche que l'essentiel du message Debezium ("source" contient aussi la position dans le WAL)
    [ordered]@{
        op     = $message.op
        before = $message.before
        after  = $message.after
        source = "$($message.source.db).$($message.source.schema).$($message.source.table)"
        ts_ms  = $message.ts_ms
    } | ConvertTo-Json -Depth 5
}

# ---------------------------------------------------------------------------
$finAssets = Get-EndOffset $TopicAssets
$finIncidents = Get-EndOffset $TopicIncidents

Write-Step "UPDATE dans PostgreSQL : la criticité de web-01 bascule entre 4 et 3"
Invoke-Sql "UPDATE assets SET criticality = CASE WHEN criticality = 4 THEN 3 ELSE 4 END WHERE hostname = 'web-01' RETURNING hostname, criticality, updated_at;"

Write-Step "INSERT dans PostgreSQL : nouvel incident sur web-01"
Invoke-Sql "INSERT INTO incidents (asset_id, attack_type, severity, status, analyst) SELECT asset_id, 'DDoS attacks-LOIC-HTTP', 'critique', 'ouvert', 'Analyste SOC 1' FROM assets WHERE hostname = 'web-01' RETURNING incident_id, attack_type, status, opened_at;"

Write-Step "Attente des événements Debezium dans Kafka"
$limite = (Get-Date).AddSeconds(30)
do {
    Start-Sleep -Seconds 1
    $nouveauxAssets = (Get-EndOffset $TopicAssets) - $finAssets
    $nouveauxIncidents = (Get-EndOffset $TopicIncidents) - $finIncidents
} while (($nouveauxAssets -lt 1 -or $nouveauxIncidents -lt 1) -and (Get-Date) -lt $limite)

if ($nouveauxAssets -lt 1 -or $nouveauxIncidents -lt 1) {
    Write-Host "Aucun événement reçu en 30 s : le connecteur est-il RUNNING ? (.\scripts\start-ingestion.ps1)" -ForegroundColor Red
    exit 1
}
Write-Host "  reçu : $nouveauxAssets message(s) sur $TopicAssets, $nouveauxIncidents sur $TopicIncidents" -ForegroundColor Green

Write-Step "Derniers messages des topics CDC"
Show-Message $TopicAssets ($finAssets + $nouveauxAssets - 1)
Show-Message $TopicIncidents ($finIncidents + $nouveauxIncidents - 1)
