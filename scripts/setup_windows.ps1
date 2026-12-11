<#
  Installation automatique sous Windows 10/11.

  Usage (PowerShell, depuis la racine du projet) :
      powershell -ExecutionPolicy Bypass -File scripts\setup_windows.ps1
      powershell -ExecutionPolicy Bypass -File scripts\setup_windows.ps1 -InstallDir D:\BigDataTools

  Ce que fait le script :
    1. installe Java 17 (Eclipse Temurin) avec winget si Java est absent
    2. cree un environnement virtuel Python dans <InstallDir>\venv-etl
    3. installe les bibliotheques de requirements.txt
    4. lance "python -m etl_optimizer check"
#>
param(
    [string]$InstallDir = "$env:USERPROFILE\BigDataTools"
)
$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
New-Item -ItemType Directory -Force $InstallDir | Out-Null

# --- 1. Python ---
$py = Get-Command python -ErrorAction SilentlyContinue
if (-not $py) {
    Write-Host "Python introuvable. Installez Python 3.10-3.12 : winget install Python.Python.3.12" -ForegroundColor Red
    exit 1
}
python --version

# --- 2. Java 17 ---
$JavaDir = Join-Path $InstallDir "jdk-17"
$javaOk = $false
if ($env:JAVA_HOME -and (Test-Path (Join-Path $env:JAVA_HOME "bin\java.exe"))) { $javaOk = $true }
elseif (Test-Path (Join-Path $JavaDir "bin\java.exe")) { $env:JAVA_HOME = $JavaDir; $javaOk = $true }
if (-not $javaOk) {
    Write-Host "Installation de Java 17 dans $JavaDir ..." -ForegroundColor Cyan
    winget install --id EclipseAdoptium.Temurin.17.JDK -e --location $JavaDir `
        --accept-package-agreements --accept-source-agreements --silent
    $env:JAVA_HOME = $JavaDir
}
[Environment]::SetEnvironmentVariable("JAVA_HOME", $env:JAVA_HOME, "User")
$env:Path = "$env:JAVA_HOME\bin;$env:Path"
& "$env:JAVA_HOME\bin\java.exe" -version

# --- 3. venv + bibliotheques ---
$Venv = Join-Path $InstallDir "venv-etl"
if (-not (Test-Path "$Venv\Scripts\python.exe")) {
    Write-Host "Creation du venv $Venv ..." -ForegroundColor Cyan
    python -m venv $Venv
}
$env:PIP_CACHE_DIR = Join-Path $InstallDir "pip-cache"
& "$Venv\Scripts\python.exe" -m pip install --upgrade pip
& "$Venv\Scripts\python.exe" -m pip install -r (Join-Path $ProjectRoot "requirements.txt")

# --- 4. verification ---
Push-Location $ProjectRoot
& "$Venv\Scripts\python.exe" -m etl_optimizer check
Pop-Location

Write-Host "`nInstallation terminee. Pour activer l'environnement :" -ForegroundColor Green
Write-Host "    $Venv\Scripts\Activate.ps1"
