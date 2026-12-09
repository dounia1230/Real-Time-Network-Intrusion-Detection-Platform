<#
.SYNOPSIS
    Build and start the complete local technical platform, using the real Airflow DAG.
.DESCRIPTION
    -Train runs a new temporal candidate. Without it, an existing production model is reused.
    -PrepareData prepares/replays the bounded sample and seeds the fictitious SOC database.
    CSV download is a separate explicit command: python scripts/download-data.py.
#>
param([switch]$Train, [switch]$PrepareData, [switch]$Build)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
function Run-Docker([string[]]$DockerArgs) {
    $ErrorActionPreference = 'Continue' # Compose progress is written to stderr in Windows PowerShell 5.
    & docker @DockerArgs 2>&1 | ForEach-Object { Write-Host $_.ToString() }
    if ($LASTEXITCODE -ne 0) { throw "Docker command failed; see the preceding output." }
}
function Wait-Healthy([string]$Service, [int]$Seconds = 900) {
    $deadline = (Get-Date).AddSeconds($Seconds)
    while ((Get-Date) -lt $deadline) {
        $id = docker compose ps -q $Service
        if ($id) {
            $state = docker inspect --format '{{.State.Health.Status}}' $id
            if ($state -eq 'healthy') { return }
        }
        Start-Sleep -Seconds 5
    }
    throw "$Service did not become healthy; inspect docker compose logs $Service."
}
python scripts/init-platform-secrets.py
if ($LASTEXITCODE -ne 0) { throw 'Credential initialization failed.' }
try {
    $ErrorActionPreference = 'Continue'
    & (Join-Path $PSScriptRoot 'start-ingestion.ps1')
} finally { $ErrorActionPreference = 'Stop' }
if ($LASTEXITCODE -ne 0) { throw 'Ingestion startup failed.' }
$needsBuild = $Build
foreach ($image in @('soc-spark:3.5.9-delta3.3.2','soc-spark-silver:3.5.9-gx1.25.0','soc-spark-ml:3.5.9-mlflow3.17.1','soc-mlflow:3.17.1','soc-superset:5.0.0','soc-demo:1')) {
    try {
        $ErrorActionPreference = 'Continue'
        docker image inspect $image *> $null
        if ($LASTEXITCODE -ne 0) { $needsBuild = $true }
    } finally { $ErrorActionPreference = 'Stop' }
}
if ($needsBuild) {
    Run-Docker @('compose','--profile','lakehouse','build','spark-bronze')
    Run-Docker @('compose','--profile','ml','--profile','silver','--profile','dashboards','--profile','demo','build','spark-silver','ml-job','mlflow','superset','demo')
}
Run-Docker @('compose','--profile','ml','up','-d','mlflow')
Wait-Healthy 'mlflow'
Run-Docker @('compose','--profile','ml','run','--rm','ml-job','/platform/bootstrap.py')
if ($PrepareData) {
    python scripts/prepare-training-data.py
    if ($LASTEXITCODE -ne 0) { throw 'Sample preparation failed; download the CSVs first.' }
    Run-Docker @('compose','--profile','demo','run','--rm','demo','generate-soc.py','seed')
    Run-Docker @('compose','--profile','replay','run','--rm','-e','DATA_DIR=/data/representative','-e','SPEEDUP=0','replay-producer')
}
Run-Docker @('compose','--profile','catalog','up','-d','openmetadata')
Wait-Healthy 'openmetadata'
Run-Docker @('compose','--profile','orchestration','run','--rm','sync-code')
Run-Docker @('compose','--profile','orchestration','up','-d','airflow')
Wait-Healthy 'airflow'
# Registry probe prints no credentials. First installation necessarily trains.
try {
    $ErrorActionPreference = 'Continue'
    docker compose --profile ml run --rm --entrypoint python3 ml-job /platform/registry_ready.py *> $null
    $registryExit = $LASTEXITCODE
} finally { $ErrorActionPreference = 'Stop' }
$needsTraining = $Train -or ($registryExit -ne 0)
if ($needsTraining) {
    Write-Host 'Running the complete Airflow DAG. Follow task logs at http://localhost:8080.'
    Run-Docker @('compose','exec','-T','airflow','python','/opt/airflow/cli.py','dags','unpause','soc_training')
    $runId = 'setup_' + [guid]::NewGuid().ToString('N')
    Run-Docker @('compose','exec','-T','airflow','python','/opt/airflow/cli.py','dags','trigger','soc_training','--run-id',$runId)
    $deadline = (Get-Date).AddHours(2)
    do {
        $state = docker compose exec -T platform-db psql -U postgres -d airflow -tAc "SELECT state FROM dag_run WHERE run_id='$runId'"
        if ($state.Trim() -eq 'failed') { throw 'Airflow DAG failed. Its resume task restores previously running streaming services.' }
        if ($state.Trim() -eq 'success') { break }
        if ((Get-Date) -gt $deadline) { throw 'DAG is still running; follow it in Airflow before restarting this script.' }
        Start-Sleep -Seconds 10
    } while ($true)
}
Run-Docker @('compose','--profile','scoring','--profile','dashboards','--profile','monitoring','up','-d','spark-scoring','serving-publisher','superset','metrics-exporter','prometheus','grafana')
Wait-Healthy 'superset'
Wait-Healthy 'spark-scoring'
python scripts/bootstrap-access.py
if ($LASTEXITCODE -ne 0) { throw 'User provisioning failed.' }
Write-Host 'Platform ready: Superset http://localhost:8088/superset/dashboard/soc/ | Grafana http://localhost:3001'
Write-Host 'MLflow http://localhost:5000 | Airflow http://localhost:8080 | OpenMetadata http://localhost:8585'
Write-Host 'Credentials are in .env. Validation/export: python scripts/check-platform.py --export'
exit 0
