<#
.SYNOPSIS
    Prépare un secret local stable puis démarre Bronze et Silver.
#>
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)

$envPath = Join-Path (Get-Location) '.env'
$existing = if (Test-Path -LiteralPath $envPath) { Get-Content -Raw -LiteralPath $envPath } else { '' }
if (-not $env:IP_HASH_SALT -and $existing -notmatch '(?m)^IP_HASH_SALT=.+$') {
    $bytes = New-Object byte[] 32
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }
    $secret = -join ($bytes | ForEach-Object { $_.ToString('x2') })
    $updated = $existing -replace '(?m)^IP_HASH_SALT=\s*$', ''
    [System.IO.File]::WriteAllText($envPath, ($updated.TrimEnd() + "`nIP_HASH_SALT=$secret`n"),
        (New-Object System.Text.UTF8Encoding($false)))
    Write-Host 'Secret IP créé dans .env (ignoré par Git). Conserver ce fichier pour les reprises.'
}

$bronze = docker compose --profile lakehouse ps --status running -q spark-bronze
if ($LASTEXITCODE -ne 0) { throw "Impossible de vérifier Bronze." }
if (-not $bronze) {
    & (Join-Path $PSScriptRoot 'start-bronze.ps1')
    if ($LASTEXITCODE -ne 0) { throw "Le démarrage de Bronze a échoué." }
}

$ready = $false
$deadline = (Get-Date).AddSeconds(120)
while ((Get-Date) -lt $deadline) {
    docker compose --profile lakehouse exec -T spark-bronze python3 -c "from pathlib import Path; import sys; sys.exit(0 if all((Path('/lakehouse/bronze') / t / '_delta_log').is_dir() for t in ['flows','assets','incidents']) else 1)"
    if ($LASTEXITCODE -eq 0) { $ready = $true; break }
    Start-Sleep -Seconds 2
}
if (-not $ready) { throw 'Les trois tables Bronze ne sont pas prêtes après 120 secondes.' }

docker compose --profile silver up -d --build spark-silver
if ($LASTEXITCODE -ne 0) { throw "Le démarrage de Silver a échoué." }
Write-Host 'Silver lancé. Logs : docker compose --profile silver logs -f spark-silver'
Write-Host 'Interface Spark Silver : http://localhost:4041'
