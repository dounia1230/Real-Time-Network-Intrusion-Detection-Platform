<#
.SYNOPSIS
    Démarre la partie ingestion de la plateforme (Kafka, PostgreSQL, Debezium, Kafka UI).

.DESCRIPTION
    Script idempotent : on peut le relancer autant de fois qu'on veut.
      1. docker compose up -d, puis attente que Kafka et Kafka Connect soient prêts ;
      2. création du topic flows.raw (3 partitions, rétention infinie) s'il n'existe pas ;
      3. enregistrement du connecteur Debezium s'il n'existe pas, puis affichage de son statut.

.EXAMPLE
    .\scripts\start-ingestion.ps1
#>

# On se place à la racine du projet (dossier parent de scripts\), d'où que le script soit lancé
Set-Location (Split-Path -Parent $PSScriptRoot)

python scripts/init-platform-secrets.py
if ($LASTEXITCODE -ne 0) { throw "Credential initialization failed" }
$SocPassword = ((Get-Content .env | Where-Object { $_ -match "^SOC_DB_PASSWORD=" }) -split "=", 2)[1]

$ConnectUrl    = "http://localhost:8083"
$Topic         = "flows.raw"
$Partitions    = 3
$ConnectorFile = "connect\register-postgres.json"
$KafkaBin      = "/kafka/bin"

function Write-Step([string]$Message) {
    Write-Host ""
    Write-Host "==> $Message" -ForegroundColor Cyan
}

function Stop-WithError([string]$Message) {
    Write-Host "ERREUR : $Message" -ForegroundColor Red
    exit 1
}

# Attend que le healthcheck Docker d'un service passe à "healthy"
function Wait-ServiceHealthy([string]$Service, [int]$TimeoutSeconds = 180) {
    $limite = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $limite) {
        $id = docker compose ps -q $Service
        if ($id) {
            $etat = docker inspect --format "{{.State.Health.Status}}" $id
            if ($etat -eq "healthy") {
                Write-Host "  $Service : healthy" -ForegroundColor Green
                return
            }
        }
        Start-Sleep -Seconds 3
    }
    Stop-WithError "$Service n'est pas prêt après $TimeoutSeconds s. Voir : docker compose logs $Service"
}

# Lance une commande Kafka dans le conteneur kafka (les avertissements sur stderr sont masqués)
function Invoke-KafkaTool([string]$Tool, [string[]]$Arguments) {
    docker compose exec -T kafka "$KafkaBin/$Tool" --bootstrap-server kafka:9092 @Arguments 2>$null
}

# ---------------------------------------------------------------------------
Write-Step "Vérification de Docker"
docker info --format "{{.ServerVersion}}" *> $null
if ($LASTEXITCODE -ne 0) { Stop-WithError "Docker ne répond pas : démarrez Docker Desktop." }
Write-Host "  Docker OK"

# ---------------------------------------------------------------------------
Write-Step "Démarrage des services (docker compose up -d)"
docker compose up -d 2>&1 | ForEach-Object { Write-Host $_.ToString() }
if ($LASTEXITCODE -ne 0) { Stop-WithError "docker compose up a échoué. Voir : docker compose logs" }

Write-Step "Attente de Kafka et de Kafka Connect"
Wait-ServiceHealthy "kafka"
Wait-ServiceHealthy "postgres"
Wait-ServiceHealthy "connect"

# ---------------------------------------------------------------------------
Write-Step "Topic $Topic"
$topics = Invoke-KafkaTool "kafka-topics.sh" @("--list")
if ($topics -contains $Topic) {
    Write-Host "  existe déjà"
} else {
    # retention.ms=-1 : Kafka garde les messages pour toujours (journal de référence Kappa)
    Invoke-KafkaTool "kafka-topics.sh" @("--create", "--if-not-exists", "--topic", $Topic,
        "--partitions", "$Partitions", "--replication-factor", "1",
        "--config", "retention.ms=-1") | Out-Null
    if ($LASTEXITCODE -ne 0) { Stop-WithError "création du topic $Topic impossible" }
    Write-Host "  créé ($Partitions partitions, retention.ms=-1)" -ForegroundColor Green
}
# Affiche la configuration réelle du topic (1re ligne de --describe)
$description = Invoke-KafkaTool "kafka-topics.sh" @("--describe", "--topic", $Topic) | Select-Object -First 1
Write-Host "  $description"
if ($description -notmatch "PartitionCount:\s*$Partitions\b" -or $description -notmatch "retention.ms=-1") {
    Write-Host "  ATTENTION : le topic n'a pas la configuration attendue (créé automatiquement ?)." -ForegroundColor Yellow
    Write-Host "  Voir la section Dépannage du README." -ForegroundColor Yellow
}

# ---------------------------------------------------------------------------
Write-Step "Connecteur Debezium"
$connecteur = Get-Content -Raw -Encoding UTF8 $ConnectorFile | ConvertFrom-Json
$connecteur.config."database.password" = $SocPassword
$nom = $connecteur.name
try {
    # ForEach-Object "déplie" la liste : Windows PowerShell 5.1 renvoie un tableau JSON
    # comme UN seul objet, et -contains ne trouverait alors jamais le nom.
    $existants = Invoke-RestMethod -Uri "$ConnectUrl/connectors" -ErrorAction Stop | ForEach-Object { $_ }
} catch {
    Stop-WithError "Kafka Connect injoignable sur $ConnectUrl : $($_.Exception.Message)"
}

if ($existants -contains $nom) {
    $currentConfig = Invoke-RestMethod -Uri "$ConnectUrl/connectors/$nom/config" -ErrorAction Stop
    $changed = $false
    foreach ($property in $connecteur.config.PSObject.Properties) {
        if ($currentConfig.($property.Name) -ne $property.Value) { $changed = $true }
    }
    if ($changed) {
        $configBody = $connecteur.config | ConvertTo-Json -Depth 10
        Invoke-RestMethod -Method Put -Uri "$ConnectUrl/connectors/$nom/config" -ContentType 'application/json' -Body $configBody -ErrorAction Stop | Out-Null
    }
    Write-Host "  $nom : configuration vérifiée"
} else {
    try {
        $corps = $connecteur | ConvertTo-Json -Depth 10
        Invoke-RestMethod -Method Post -Uri "$ConnectUrl/connectors" -ContentType "application/json" `
            -Body $corps -ErrorAction Stop | Out-Null
        Write-Host "  $nom : enregistré" -ForegroundColor Green
    } catch {
        Stop-WithError "enregistrement du connecteur refusé : $($_.ErrorDetails.Message)"
    }
}

# Le connecteur met quelques secondes à démarrer : on attend l'état RUNNING (60 s max)
$statut = $null
for ($i = 0; $i -lt 20; $i++) {
    try {
        $statut = Invoke-RestMethod -Uri "$ConnectUrl/connectors/$nom/status" -ErrorAction Stop
        $etatTache = if ($statut.tasks.Count -gt 0) { $statut.tasks[0].state } else { "AUCUNE" }
        if ($statut.connector.state -eq "RUNNING" -and $etatTache -eq "RUNNING") { break }
        if ($statut.connector.state -eq "FAILED" -or $etatTache -eq "FAILED") { break }
    } catch { }
    Start-Sleep -Seconds 3
}
if ($null -eq $statut) { Stop-WithError "statut du connecteur $nom introuvable" }

$etatTache = if ($statut.tasks.Count -gt 0) { $statut.tasks[0].state } else { "AUCUNE" }
$couleur = if ($statut.connector.state -eq "RUNNING" -and $etatTache -eq "RUNNING") { "Green" } else { "Red" }
Write-Host "  connecteur : $($statut.connector.state)" -ForegroundColor $couleur
Write-Host "  tâche 0    : $etatTache" -ForegroundColor $couleur
if ($couleur -eq "Red") {
    if ($statut.tasks.Count -gt 0 -and $statut.tasks[0].trace) {
        Write-Host ($statut.tasks[0].trace -split "`n" | Select-Object -First 5 | Out-String)
    }
    Stop-WithError "le connecteur n'est pas RUNNING. Voir : docker compose logs connect"
}

# ---------------------------------------------------------------------------
Write-Step "Topics Kafka"
Invoke-KafkaTool "kafka-topics.sh" @("--list") |
    Where-Object { $_ -notmatch "^(__|connect_)" } |
    ForEach-Object { Write-Host "  $_" }

Write-Host ""
Write-Host "Ingestion prête." -ForegroundColor Green
Write-Host "  Kafka UI           : http://localhost:8090"
Write-Host "  Kafka Connect REST : $ConnectUrl/connectors/$nom/status"
Write-Host "  Rejeu (10 000 flux): docker compose --profile replay run --rm -e LIMIT=10000 replay-producer"
Write-Host "  Test du CDC        : .\scripts\test-cdc.ps1"
